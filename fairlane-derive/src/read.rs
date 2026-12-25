//! What both derives read: the enum's words, each variant's, and the refusals of every other word.
//! One reader serves both, so a word means the same and is refused the same in each.
//!
//! A list is split at its top-level commas before any word is read: a group is one token, so a
//! comma inside one stays in its piece, and the split cannot fail. Each piece is then read alone,
//! as one word, and every refusal of every word is kept. So no word's refusal can stop the reading
//! of another, and the reader never returns early.

use core::{fmt::Display, mem};

use proc_macro2::{Group, Span, TokenStream, TokenTree};
use syn::{
  Attribute, Expr, Fields, GenericParam, Generics, Ident, LitStr, MacroDelimiter, Meta, Path,
  PathSegment, Token, Variant,
  ext::IdentExt,
  parse::{ParseStream, Parser},
  punctuated::Punctuated,
  spanned::Spanned,
  token,
  visit::Visit,
};

/// The refusal of a `crate` that is not a path in a string.
const CRATE: &str = "`crate` takes a path to fairlane, such as \"my_crate::fairlane\"";

/// The refusal of a `name` that is not a string.
const NAME: &str = "`name = \"…\"` is the lane's name: it takes a string, such as \
                    `name = \"bulk\"`";

/// The refusal of a `lane = …` that is not one identifier in a string.
const SHORT: &str = "`lane = \"…\"` names the lane enum this derive writes: it takes one \
                     identifier, such as `lane = \"Urgency\"`";

/// The refusal of a `lane(type = …)` that is not one identifier in a string.
const LONG: &str = "`lane(type = \"…\")` names the lane enum this derive writes: it takes one \
                    identifier, such as `lane(type = \"Urgency\")`";

/// The refusal of a `lane(…)` with no `type`.
const LANE_LIST: &str = "`lane(…)` takes `type = \"…\"` and optionally `derive(…)`";

/// The refusal of a `derive` inside `lane(…)` with no parentheses or with a value.
const DERIVE_LIST: &str =
  "`derive` takes a list of derives in parentheses: `derive(PartialOrd, Ord)`";

/// The refusal of an empty `derive()` inside `lane(…)`.
const EMPTY_DERIVES: &str = "`derive(…)` needs at least one derive: `derive(PartialOrd, Ord)`";

/// The refusal of an item inside `derive(…)` that is not a path.
const DERIVE_PATH: &str =
  "`derive(…)` takes paths to derive macros, such as `PartialOrd` or `serde::Serialize`";

/// The six derives `#[derive(Routed)]` writes on the lane enum already, plus `Lane` itself.
const ALREADY_ON_LANE: &[&str] = &["Clone", "Copy", "PartialEq", "Eq", "Hash", "Debug", "Lane"];

/// The refusal of `ident`, in the derives' reserved namespace, by its name.
fn reserved_name(ident: &Ident) -> String {
  format!(
    "`{}` begins with `__fairlane`: identifiers beginning with `__fairlane` are reserved for \
     fairlane's derives",
    ident.unraw()
  )
}

/// Every keyword of Rust, strict or reserved, in any edition: those strict in every edition; those
/// strict from 2018, `async` to `dyn`; those reserved in every edition, `abstract` to `yield`; and
/// those reserved from 2018 and from 2024, `try` and `gen`. The derive cannot know the caller's
/// edition, so none of them names the lane enum; the raw form, `r#gen`, names it in every edition.
const KEYWORDS: &[&str] = &[
  "as", "break", "const", "continue", "crate", "else", "enum", "extern", "false", "fn", "for",
  "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref", "return", "self",
  "Self", "static", "struct", "super", "trait", "true", "type", "unsafe", "use", "where", "while",
  "async", "await", "dyn", "abstract", "become", "box", "do", "final", "macro", "override", "priv",
  "typeof", "unsized", "virtual", "yield", "try", "gen",
];

/// Whether `ident` is in the derives' reserved namespace. Every private name a derive binds or
/// writes begins with `__fairlane_`, so no name of its input may begin with `__fairlane`. Its
/// public names are the lane enum `#[derive(Routed)]` writes, named by `lane` or `<Message>Lane`,
/// with its variants, and the trait impls.
fn reserved(ident: &Ident) -> bool {
  ident.unraw().to_string().starts_with("__fairlane")
}

/// Refuses `ident` where it is in the derives' reserved namespace.
pub(crate) fn not_reserved(ident: &Ident, errors: &mut Errors) {
  if reserved(ident) {
    errors.push(syn::Error::new(ident.span(), reserved_name(ident)));
  }
}

/// The derive that reads: it decides the enum's words, and what a variant may carry.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Derive {
  /// `#[derive(Lane)]`: each variant is a lane, with no field and no discriminant.
  Lane,
  /// `#[derive(Routed)]`: each variant is a message's, whose fields and discriminant are its own.
  Routed,
}

impl Derive {
  /// The enum's words, as the refusal of another word names them.
  fn enum_words(self) -> &'static str {
    match self {
      Self::Lane => "`crate = \"…\"`",
      Self::Routed => "`lane = \"…\"` and `crate = \"…\"`",
    }
  }
}

/// One word of a list, as written: its path, and what follows the path.
struct Word {
  path: Path,
  rest: Rest,
  /// The whole word, for a refusal of all of it.
  tokens: TokenStream,
}

/// What follows a word's path.
enum Rest {
  /// Nothing: `express`.
  Bare,
  /// `= …`: the `=`, and every token after it.
  Value(Token![=], TokenStream),
  /// `(…)`, and nothing after it.
  List(Group),
  /// Anything else.
  Other(TokenStream),
}

impl Word {
  /// Whether the word's path is this one name, written raw or not.
  fn is(&self, name: &str) -> bool {
    is_ident(&self.path, name)
  }

  /// The word as a refusal quotes it.
  fn text(&self) -> String {
    path_text(&self.path)
  }

  /// A refusal of the word, at its path.
  fn refuse(&self, message: impl Display) -> syn::Error {
    syn::Error::new_spanned(&self.path, message)
  }
}

/// The words of every `#[fairlane(…)]` among `attrs`, in order. An attribute that is not a list in
/// parentheses, and a piece of a list that is no word, are refused into `errors`.
fn words(attrs: &[Attribute], errors: &mut Errors) -> Vec<Word> {
  let mut words = Vec::new();
  for attr in fairlane_attrs(attrs) {
    match &attr.meta {
      Meta::List(list) if matches!(list.delimiter, MacroDelimiter::Paren(_)) => {
        words.extend(list_words(list.tokens.clone(), errors));
      }
      _ => errors.push(syn::Error::new_spanned(
        attr,
        "`#[fairlane]` takes its words in parentheses: `#[fairlane(…)]`",
      )),
    }
  }
  words
}

/// The words of one list, split at its top-level commas first. A piece that is no word, and a
/// comma with no word before it, are refused into `errors`; a comma at the end is allowed.
fn list_words(tokens: TokenStream, errors: &mut Errors) -> Vec<Word> {
  // Each piece, with the comma that ends it.
  let mut pieces: Vec<(TokenStream, Option<Span>)> = Vec::new();
  let mut piece = TokenStream::new();
  for tree in tokens {
    match tree {
      TokenTree::Punct(punct) if punct.as_char() == ',' => {
        pieces.push((mem::take(&mut piece), Some(punct.span())));
      }
      tree => piece.extend([tree]),
    }
  }
  pieces.push((piece, None));

  let mut words = Vec::new();
  for (piece, comma) in pieces {
    if piece.is_empty() {
      if let Some(comma) = comma {
        errors.push(syn::Error::new(
          comma,
          "a word is missing before this comma",
        ));
      }
      continue;
    }
    match word(piece) {
      Ok(word) => words.push(word),
      Err(error) => errors.push(error),
    }
  }
  words
}

/// One piece of a list as a word: a path, then nothing, `= …`, `(…)`, or anything else. A piece
/// that does not begin with a path is refused.
fn word(piece: TokenStream) -> syn::Result<Word> {
  let parser = |input: ParseStream<'_>| -> syn::Result<(Path, Rest)> {
    let path = input.call(word_path)?;
    let rest = if input.is_empty() {
      Rest::Bare
    } else if input.peek(Token![=]) {
      Rest::Value(input.parse()?, input.parse()?)
    } else if input.peek(token::Paren) {
      let group: Group = input.parse()?;
      let after: TokenStream = input.parse()?;
      if after.is_empty() {
        Rest::List(group)
      } else {
        let mut other = TokenStream::from(TokenTree::Group(group));
        other.extend(after);
        Rest::Other(other)
      }
    } else {
      Rest::Other(input.parse()?)
    };
    Ok((path, rest))
  };
  match parser.parse2(piece.clone()) {
    Ok((path, rest)) => Ok(Word {
      path,
      rest,
      tokens: piece,
    }),
    Err(error) => Err(syn::Error::new(error.span(), "a word goes here")),
  }
}

/// A word's path: identifiers, keywords among them, joined by `::`. A `::` is taken only where an
/// identifier follows it: in `express::<u8>`, the path is `express`, and the rest is what follows
/// it, which the word's own check refuses by the word's name.
fn word_path(input: ParseStream<'_>) -> syn::Result<Path> {
  let leading_colon: Option<Token![::]> = input.parse()?;
  let mut segments = Punctuated::new();
  segments.push_value(PathSegment::from(input.call(Ident::parse_any)?));
  while input.peek(Token![::]) {
    let ahead = input.fork();
    ahead.parse::<Token![::]>()?;
    if !ahead.peek(Ident::peek_any) {
      break;
    }
    segments.push_punct(input.parse()?);
    segments.push_value(PathSegment::from(input.call(Ident::parse_any)?));
  }
  Ok(Path {
    leading_colon,
    segments,
  })
}

/// The one string a word's value is: `= "…"`, and nothing after the string. Else `refusal`, at
/// what stands there instead: the refusal names the word, as no reading of a literal would. A
/// string with a suffix is refused by its own refusal, which names the suffix: no word reads one.
fn string(word: &Word, refusal: &str) -> syn::Result<LitStr> {
  match &word.rest {
    Rest::Value(eq, value) if value.is_empty() => Err(syn::Error::new_spanned(eq, refusal)),
    Rest::Value(_, value) => {
      let string = syn::parse2::<LitStr>(value.clone())
        .map_err(|_| syn::Error::new_spanned(value, refusal))?;
      if string.suffix().is_empty() {
        Ok(string)
      } else {
        Err(syn::Error::new(
          string.span(),
          format!(
            "`{}` takes a string with no suffix: remove `{}`",
            word.text(),
            string.suffix()
          ),
        ))
      }
    }
    Rest::Bare => Err(word.refuse(refusal)),
    Rest::List(group) => Err(syn::Error::new(group.span(), refusal)),
    Rest::Other(other) => Err(syn::Error::new_spanned(other, refusal)),
  }
}

/// `name` as one identifier, a raw one among them, outside the reserved namespace and no keyword
/// of any edition; else `refusal`, or the refusal of the keyword by its name, or the reserved
/// namespace's own, at the string.
fn one_identifier(name: &LitStr, refusal: &str) -> syn::Result<Ident> {
  // Any identifier first, a keyword among them, so that a keyword is refused as one.
  let ident = name
    .parse_with(Ident::parse_any)
    .map_err(|_| syn::Error::new(name.span(), refusal))?;
  // A raw identifier is written `r#…`, so it is never one of these.
  let text = ident.to_string();
  if KEYWORDS.contains(&text.as_str()) {
    return Err(syn::Error::new(
      name.span(),
      format!(
        "`{text}` is a Rust keyword in at least one edition: the lane enum cannot take it as its \
         name"
      ),
    ));
  }
  if text == "_" {
    return Err(syn::Error::new(name.span(), refusal));
  }
  if reserved(&ident) {
    return Err(syn::Error::new(name.span(), reserved_name(&ident)));
  }
  Ok(ident)
}

/// `crate = "…"`'s path, read as the emitted `use` takes it: identifiers, a raw one among them,
/// joined by `::`, with no generic arguments. A path keyword stands only where Rust takes it:
/// `crate` and `self` first, with no `::` before them; `super` first, with no `::` before it, or
/// after a `self` or `super` that leads the path; and `Self` nowhere. Each is refused by name where
/// it stands elsewhere. Any other keyword of any edition is refused by name too: the derive cannot
/// know the caller's edition, so a segment such as `async` is written raw, `r#async`, and emitted
/// raw. A segment of the reserved namespace is refused; any other failure is `crate`'s own
/// refusal.
fn crate_path(value: &LitStr) -> syn::Result<Path> {
  let path = value
    .parse_with(|input: ParseStream<'_>| {
      let leading_colon: Option<Token![::]> = input.parse()?;
      let mut segments = Punctuated::new();
      loop {
        segments.push_value(PathSegment::from(input.call(Ident::parse_any)?));
        if input.is_empty() {
          break;
        }
        segments.push_punct(input.parse::<Token![::]>()?);
      }
      Ok(Path {
        leading_colon,
        segments,
      })
    })
    .map_err(|_| syn::Error::new(value.span(), CRATE))?;
  let mut errors = Errors::default();
  // Whether every segment so far is `self` or `super`, with no `::` before the first.
  let mut leading = path.leading_colon.is_none();
  for (at, segment) in path.segments.iter().enumerate() {
    let text = segment.ident.to_string();
    match text.as_str() {
      "crate" | "self" if at == 0 && path.leading_colon.is_none() => {}
      "super" if leading => {}
      "crate" | "self" | "super" | "Self" => {
        errors.push(syn::Error::new(value.span(), misplaced_keyword(&text)));
      }
      "_" => errors.push(syn::Error::new(value.span(), CRATE)),
      _ if KEYWORDS.contains(&text.as_str()) => errors.push(syn::Error::new(
        value.span(),
        format!(
          "in `crate = \"…\"`, `{text}` is a Rust keyword in at least one edition: write it raw, \
           `r#{text}`"
        ),
      )),
      _ if reserved(&segment.ident) => {
        errors.push(syn::Error::new(value.span(), reserved_name(&segment.ident)))
      }
      _ => {}
    }
    leading = leading && matches!(text.as_str(), "self" | "super");
  }
  errors.finish()?;
  Ok(path)
}

/// The refusal of a path keyword where `crate = "…"`'s path cannot take it.
fn misplaced_keyword(keyword: &str) -> String {
  match keyword {
    "super" => {
      "in `crate = \"…\"`, `super` can only begin the path, or follow `self` or `super` there"
        .to_owned()
    }
    "Self" => "in `crate = \"…\"`, `Self` cannot stand: it names no path to fairlane".to_owned(),
    _ => format!("in `crate = \"…\"`, `{keyword}` can only begin the path, with no `::` before it"),
  }
}

/// The enum's own words.
pub(crate) struct Container {
  /// `crate = "…"`: the root of every path the derive emits.
  pub(crate) krate: Option<Path>,
  /// `lane = "…"`, or `lane(type = "…")`: the name of the lane enum `#[derive(Routed)]` writes.
  pub(crate) lane: Option<Ident>,
  /// Whether a `lane` word is given at all: one that is given and refused leaves the lane enum's
  /// name unknown, where none given leaves the default.
  pub(crate) lane_given: bool,
  /// `lane(type = "…", derive(…))`: extra derives appended to the lane enum.
  pub(crate) derives: Vec<Path>,
}

/// The enum's words: `crate = "…"`, and for `#[derive(Routed)]` the lane enum's name and
/// optional derives. Each word's first occurrence gives its value; a later one is refused as given
/// twice, and its value is still read, and refused where it is no value of the word's.
pub(crate) fn container(attrs: &[Attribute], derive: Derive, errors: &mut Errors) -> Container {
  let mut krate: Option<Path> = None;
  let mut lane: Option<Ident> = None;
  let mut derives: Vec<Path> = Vec::new();
  let (mut crates, mut lanes) = (0_usize, 0_usize);
  for word in words(attrs, errors) {
    if word.is("crate") {
      crates += 1;
      if crates > 1 {
        errors.push(word.refuse("`crate` is given twice"));
      }
      let path = string(&word, CRATE).and_then(|value| crate_path(&value));
      match path {
        Ok(path) if crates == 1 => krate = Some(path),
        Ok(_) => {}
        Err(error) => errors.push(error),
      }
    } else if derive == Derive::Routed && word.is("lane") {
      lanes += 1;
      if lanes > 1 {
        errors.push(word.refuse("`lane` is given twice"));
      }
      let (name, extra) = lane_word(&word, errors);
      if lanes == 1 {
        lane = name;
        derives = extra;
      }
    } else {
      errors.push(word.refuse(format!(
        "unknown word `{}` on the enum: the enum takes {}",
        word.text(),
        derive.enum_words()
      )));
    }
  }
  Container {
    krate,
    lane,
    lane_given: lanes > 0,
    derives,
  }
}

/// The lane enum's name and optional extra derives, from a `lane` word in either form. The name is
/// one identifier, which names a type the derive writes beside the message, so neither a path nor
/// generic arguments mean anything. Each refusal quotes the form the declaration used, and goes
/// into `errors`. Every word inside the long form is read, and `type` and `derive` are checked as
/// they are read.
fn lane_word(word: &Word, errors: &mut Errors) -> (Option<Ident>, Vec<Path>) {
  let Rest::List(group) = &word.rest else {
    return match string(word, SHORT).and_then(|value| one_identifier(&value, SHORT)) {
      Ok(name) => (Some(name), Vec::new()),
      Err(error) => {
        errors.push(error);
        (None, Vec::new())
      }
    };
  };
  let mut name: Option<Ident> = None;
  let mut derives: Vec<Path> = Vec::new();
  let (mut types, mut derive_words) = (0_usize, 0_usize);
  for inner in list_words(group.stream(), errors) {
    if inner.is("type") {
      types += 1;
      if types > 1 {
        errors.push(inner.refuse("`type` is given twice"));
      }
      match string(&inner, LONG).and_then(|value| one_identifier(&value, LONG)) {
        Ok(read) if types == 1 => name = Some(read),
        Ok(_) => {}
        Err(error) => errors.push(error),
      }
    } else if inner.is("derive") {
      derive_words += 1;
      if derive_words > 1 {
        errors.push(inner.refuse("`derive` is given twice"));
      }
      let list = derive_list(&inner, errors);
      if derive_words == 1 {
        derives = list;
      }
    } else {
      errors.push(inner.refuse(format!(
        "unknown word `{}` in `lane(…)`: it takes `type = \"…\"` and `derive(…)`",
        inner.text()
      )));
    }
  }
  if types == 0 {
    errors.push(syn::Error::new_spanned(&word.tokens, LANE_LIST));
  }
  (name, derives)
}

/// Reads `derive(Path1, Path2, …)` inside `lane(…)`: comma-separated paths, trailing comma
/// allowed. Refuses missing parentheses, values, empty lists, non-paths, and any of the six
/// derives already written on the lane enum or `Lane` (by last segment). Duplicate user derives
/// within one list are left to rustc.
fn derive_list(word: &Word, errors: &mut Errors) -> Vec<Path> {
  let group = match &word.rest {
    Rest::List(group) => group,
    Rest::Bare => {
      errors.push(word.refuse(DERIVE_LIST));
      return Vec::new();
    }
    Rest::Value(eq, value) if value.is_empty() => {
      errors.push(syn::Error::new_spanned(eq, DERIVE_LIST));
      return Vec::new();
    }
    Rest::Value(_, value) => {
      errors.push(syn::Error::new_spanned(value, DERIVE_LIST));
      return Vec::new();
    }
    Rest::Other(other) => {
      errors.push(syn::Error::new_spanned(other, DERIVE_LIST));
      return Vec::new();
    }
  };
  let stream = group.stream();
  if stream.is_empty() {
    errors.push(syn::Error::new_spanned(&word.tokens, EMPTY_DERIVES));
    return Vec::new();
  }
  let mut pieces: Vec<(TokenStream, Option<Span>)> = Vec::new();
  let mut piece = TokenStream::new();
  for tree in stream {
    match tree {
      TokenTree::Punct(punct) if punct.as_char() == ',' => {
        pieces.push((mem::take(&mut piece), Some(punct.span())));
      }
      tree => piece.extend([tree]),
    }
  }
  pieces.push((piece, None));

  let mut paths = Vec::new();
  for (piece, comma) in pieces {
    if piece.is_empty() {
      if let Some(comma) = comma {
        errors.push(syn::Error::new(
          comma,
          "a word is missing before this comma",
        ));
      }
      continue;
    }
    let parsed = (|input: ParseStream<'_>| -> syn::Result<Path> {
      let path = input.call(Path::parse_mod_style)?;
      if !input.is_empty() {
        return Err(input.error(DERIVE_PATH));
      }
      Ok(path)
    })
    .parse2(piece.clone());
    match parsed {
      Ok(path) => {
        if let Some(last) = path.segments.last() {
          let name = last.ident.unraw().to_string();
          if ALREADY_ON_LANE.contains(&name.as_str()) {
            errors.push(syn::Error::new_spanned(
              &path,
              format!("`{name}` is on the lane enum already"),
            ));
            continue;
          }
        }
        paths.push(path);
      }
      Err(_) => errors.push(syn::Error::new_spanned(&piece, DERIVE_PATH)),
    }
  }
  paths
}

/// One variant, read: its lane.
pub(crate) struct LaneVariant<'a> {
  pub(crate) ident: &'a Ident,
  /// The variant's attributes, for the lint levels its lane takes.
  pub(crate) attrs: &'a [Attribute],
  pub(crate) name: String,
  pub(crate) name_span: Span,
  /// The span of the `express` word, where it is given.
  pub(crate) express: Option<Span>,
}

/// Every variant's lane, in declaration order, with the checks across them: an express lane comes
/// before every lane that is not, and no two lanes share a name. A variant refused here has no
/// lane; its refusals are in `errors`.
pub(crate) fn variants<'a>(
  variants: &'a Punctuated<Variant, Token![,]>,
  derive: Derive,
  errors: &mut Errors,
) -> Vec<LaneVariant<'a>> {
  let mut lanes: Vec<LaneVariant<'a>> = Vec::with_capacity(variants.len());
  for variant in variants {
    if let Some(lane) = self::variant(variant, derive, errors) {
      if let Some(express) = lane.express
        && lanes.iter().any(|earlier| earlier.express.is_none())
      {
        errors.push(syn::Error::new(
          express,
          "an express lane must come before every lane that is not express",
        ));
      }
      if let Some(earlier) = lanes.iter().find(|earlier| earlier.name == lane.name) {
        errors.push(syn::Error::new(
          lane.name_span,
          format!(
            "the lane name \"{}\" is given to `{}` already",
            lane.name, earlier.ident
          ),
        ));
      }
      lanes.push(lane);
    }
  }
  lanes
}

/// One variant's words, and what it may carry: its lane, or `None` where it is refused.
fn variant<'a>(
  variant: &'a Variant,
  derive: Derive,
  errors: &mut Errors,
) -> Option<LaneVariant<'a>> {
  let mut fine = true;
  not_reserved(&variant.ident, errors);
  // A lane is a unit variant, indexed by its place. A message's fields and discriminant are its
  // own, and nothing reads them.
  if derive == Derive::Lane {
    if !matches!(variant.fields, Fields::Unit) {
      errors.push(syn::Error::new_spanned(
        &variant.fields,
        "a lane is a unit variant: it cannot carry fields",
      ));
      fine = false;
    }
    if let Some((_, discriminant)) = &variant.discriminant {
      errors.push(syn::Error::new_spanned(
        discriminant,
        "a lane takes its index from its place in the declaration: remove the discriminant",
      ));
      fine = false;
    }
  }
  // A word written on a field would be inert, under either derive: each is refused by its name,
  // beside any refusal of the fields themselves, and so is a field's name in the reserved
  // namespace. A message's variant keeps its lane.
  for field in &variant.fields {
    misplaced(&field.attrs, Place::Field, errors);
    if let Some(ident) = &field.ident {
      not_reserved(ident, errors);
    }
  }

  // A variant with a refused word has no lane: a lane read from its other words would only add
  // refusals that follow from the first.
  let mut refused = Errors::default();
  let mut express: Option<Span> = None;
  let mut name: Option<LitStr> = None;
  let (mut expresses, mut names) = (0_usize, 0_usize);
  for word in words(&variant.attrs, &mut refused) {
    if word.is("express") {
      expresses += 1;
      if expresses > 1 {
        refused.push(word.refuse("`express` is given twice"));
      }
      if !matches!(word.rest, Rest::Bare) {
        refused.push(word.refuse("`express` takes no value"));
      } else if expresses == 1 {
        express = Some(word.path.span());
      }
    } else if word.is("name") {
      names += 1;
      if names > 1 {
        refused.push(word.refuse("`name` is given twice"));
      }
      let value = string(&word, NAME).and_then(|value| {
        if value.value().is_empty() {
          Err(syn::Error::new(
            value.span(),
            "a lane's name cannot be empty",
          ))
        } else {
          Ok(value)
        }
      });
      match value {
        Ok(value) if names == 1 => name = Some(value),
        Ok(_) => {}
        Err(error) => refused.push(error),
      }
    } else {
      refused.push(word.refuse(format!(
        "unknown word `{}` on a variant: a variant takes `express` and `name = \"…\"`",
        word.text()
      )));
    }
  }
  if let Err(error) = refused.finish() {
    errors.push(error);
    fine = false;
  }

  fine.then(|| {
    let (name, name_span) = match name {
      Some(name) => (name.value(), name.span()),
      None => (
        snake_case(&variant.ident.unraw().to_string()),
        variant.ident.span(),
      ),
    };
    LaneVariant {
      ident: &variant.ident,
      attrs: &variant.attrs,
      name,
      name_span,
      express,
    }
  })
}

/// A place that takes no word.
#[derive(Clone, Copy)]
enum Place {
  Field,
  Parameter,
}

impl Place {
  /// The refusal of a word written there.
  fn refusal(self, word: &str) -> String {
    match self {
      Self::Field => format!(
        "`{word}` on a field: a field takes no word, and `express` and `name = \"…\"` go on the \
         variant"
      ),
      Self::Parameter => {
        format!("`{word}` on a generic parameter: a generic parameter takes no word")
      }
    }
  }

  /// The refusal of an attribute written there that holds no word.
  fn bare(self) -> &'static str {
    match self {
      Self::Field => "a field takes no word: `express` and `name = \"…\"` go on the variant",
      Self::Parameter => "a generic parameter takes no word",
    }
  }
}

/// Refuses every `#[fairlane(…)]` among `attrs`, where `place` takes no word: each word by its
/// name, and an attribute that holds none as a whole.
fn misplaced(attrs: &[Attribute], place: Place, errors: &mut Errors) {
  for attr in fairlane_attrs(attrs) {
    let words = match &attr.meta {
      Meta::List(list) if matches!(list.delimiter, MacroDelimiter::Paren(_)) => {
        list_words(list.tokens.clone(), errors)
      }
      _ => Vec::new(),
    };
    if words.is_empty() {
      errors.push(syn::Error::new_spanned(attr, place.bare()));
    }
    for word in words {
      errors.push(word.refuse(place.refusal(&word.text())));
    }
  }
}

/// An enum's generic parameters take no word: one written there would be inert, so each is
/// refused by its name. Nor may a parameter take a name of the reserved namespace. What a derive
/// copies of them onto its impl is read for attributes by [`Copied`]; a parameter itself is not,
/// as its own attributes are its lint levels and the words checked here.
pub(crate) fn generics(generics: &Generics, errors: &mut Errors) {
  for param in &generics.params {
    let (attrs, ident) = match param {
      GenericParam::Lifetime(param) => (&param.attrs, &param.lifetime.ident),
      GenericParam::Type(param) => (&param.attrs, &param.ident),
      GenericParam::Const(param) => (&param.attrs, &param.ident),
    };
    misplaced(attrs, Place::Parameter, errors);
    not_reserved(ident, errors);
    match param {
      GenericParam::Lifetime(_) => {}
      GenericParam::Type(param) => {
        let mut copied = Copied(&mut *errors);
        for bound in &param.bounds {
          copied.visit_type_param_bound(bound);
        }
      }
      GenericParam::Const(param) => Copied(&mut *errors).visit_type(&param.ty),
    }
  }
  if let Some(clause) = &generics.where_clause {
    let mut copied = Copied(errors);
    for predicate in &clause.predicates {
      copied.visit_where_predicate(predicate);
    }
  }
}

/// Reads what a derive copies of the generics onto its impl, a type parameter's bounds, a const
/// parameter's type and the where clause, for attributes. Each is refused by its name: on the
/// impl, outside the item it is written on, a derive helper's attribute is out of scope. syn's
/// visitor reaches every attribute of that syntax, on a parameter of a function pointer's type or
/// of a `for<…>`, and in a binding's arguments. An expression there is copied verbatim and not
/// read, and a macro's arguments are the macro's own.
struct Copied<'e>(&'e mut Errors);

impl<'ast> Visit<'ast> for Copied<'_> {
  fn visit_attribute(&mut self, attr: &'ast Attribute) {
    self.0.push(syn::Error::new_spanned(
      attr,
      format!(
        "`#[{}]` inside the generics: a derive copies them onto its impl, where an attribute \
         would stand outside the item it is written on; remove it",
        path_text(attr.path())
      ),
    ));
  }

  fn visit_expr(&mut self, _: &'ast Expr) {}
}

/// Refuses a type parameter named like the message: the impl's header names the message inside the
/// message's generics, where such a parameter would hide it. Everything else the impl reaches from
/// the caller's crate, the trait and the lane enum, is bound outside those generics, where no
/// parameter is in scope.
pub(crate) fn shadowing(generics: &Generics, message: &Ident, errors: &mut Errors) {
  let message = message.unraw();
  for param in generics.type_params() {
    if param.ident.unraw() == message {
      errors.push(syn::Error::new(
        param.ident.span(),
        format!(
          "a generic parameter cannot take the message's own name `{message}`: the derive's \
           impl names the message by it"
        ),
      ));
    }
  }
}

/// Refuses a const parameter named like the lane enum. Written beside the message, the lane enum
/// would be read in the parameter's place wherever a type argument of the message names it bare,
/// as in `Slot<JobLane>`, and change what the caller's own declaration means. A type parameter of
/// that name hides the lane enum instead, inside the message, so it changes nothing and stays.
pub(crate) fn named_like_the_lane_enum(
  generics: &Generics,
  lane_enum: &Ident,
  errors: &mut Errors,
) {
  let lane_enum = lane_enum.unraw();
  for param in generics.const_params() {
    if param.ident.unraw() == lane_enum {
      errors.push(syn::Error::new(
        param.ident.span(),
        format!(
          "a const parameter cannot take the lane enum's name `{lane_enum}`: beside the message, \
           the lane enum would be read in its place where a type argument names it bare, as in \
           `Slot<{lane_enum}>`. Rename the parameter, or name the lane enum with `lane = \"…\"`"
        ),
      ));
    }
  }
}

/// Refuses a relative `crate = "…"` path that begins with `name`: in the enum's module, that item
/// would be read in the path's place. The path from the crate root, `::…`, reaches the crate all
/// the same.
pub(crate) fn crate_named_like(krate: &Path, name: &Ident, bearer: &str, errors: &mut Errors) {
  let Some(first) = krate.segments.first() else {
    return;
  };
  if krate.leading_colon.is_none() && first.ident.unraw() == name.unraw() {
    // The path as the caller can write it again: a raw segment keeps its `r#`, so that the
    // suggestion parses.
    let path = krate
      .segments
      .iter()
      .map(|segment| segment.ident.to_string())
      .collect::<Vec<_>>()
      .join("::");
    errors.push(syn::Error::new(
      first.ident.span(),
      format!(
        "`crate = \"{path}\"` begins with `{item}`, {bearer}, \
         which would be read in its place: write `crate = \"::{path}\"`",
        item = name.unraw()
      ),
    ));
  }
}

fn fairlane_attrs(attrs: &[Attribute]) -> impl Iterator<Item = &Attribute> {
  attrs
    .iter()
    .filter(|attr| is_ident(attr.path(), "fairlane"))
}

/// Whether `path` is the one identifier `name`, written raw or not: rustc reads `r#fairlane` as
/// `fairlane`, so a derive does too.
pub(crate) fn is_ident(path: &Path, name: &str) -> bool {
  path.get_ident().is_some_and(|ident| ident.unraw() == name)
}

/// A path as a refusal quotes it: each segment unraw, and a leading `::` kept.
fn path_text(path: &Path) -> String {
  let segments = path
    .segments
    .iter()
    .map(|segment| segment.ident.unraw().to_string())
    .collect::<Vec<_>>()
    .join("::");
  if path.leading_colon.is_some() {
    format!("::{segments}")
  } else {
    segments
  }
}

/// `HttpServer` and `HTTPServer` read `http_server`; `V2Lane` reads `v2_lane`.
pub(crate) fn snake_case(name: &str) -> String {
  let chars: Vec<char> = name.chars().collect();
  let mut out = String::with_capacity(name.len() + 4);
  for (at, &c) in chars.iter().enumerate() {
    if c.is_uppercase() {
      let boundary = at > 0 && {
        let before = chars[at - 1];
        let after_is_lower = chars.get(at + 1).is_some_and(|next| next.is_lowercase());
        before != '_'
          && (before.is_lowercase()
            || before.is_ascii_digit()
            || (before.is_uppercase() && after_is_lower))
      };
      if boundary {
        out.push('_');
      }
      out.extend(c.to_lowercase());
    } else {
      out.push(c);
    }
  }
  out
}

/// Every refusal of one derive, reported together.
#[derive(Default)]
pub(crate) struct Errors(Option<syn::Error>);

impl Errors {
  pub(crate) fn push(&mut self, error: syn::Error) {
    match &mut self.0 {
      Some(first) => first.combine(error),
      None => self.0 = Some(error),
    }
  }

  pub(crate) fn finish(self) -> syn::Result<()> {
    self.0.map_or(Ok(()), Err)
  }
}
