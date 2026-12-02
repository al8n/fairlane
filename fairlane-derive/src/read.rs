//! What both derives read: the enum's words, each variant's, and the refusals of every other word.
//! One reader serves both, so a word means the same and is refused the same in each.
//!
//! A list is split at its top-level commas before any word is read: a group is one token, so a
//! comma inside one stays in its piece, and the split cannot fail. Each piece is then read alone,
//! as one word, and every refusal of every word is kept. So no word's refusal can stop the reading
//! of another, and the reader never returns early.

use core::{fmt::Display, mem};

use proc_macro2::{Delimiter, Group, Punct, Span, TokenStream, TokenTree};
use quote::ToTokens;
use syn::{
  Attribute, Fields, GenericParam, Generics, Ident, LitStr, MacroDelimiter, Meta, Path,
  PathSegment, Token, Variant,
  ext::IdentExt,
  parse::{ParseStream, Parser},
  punctuated::Punctuated,
  spanned::Spanned,
  token,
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
const LANE_LIST: &str = "`lane(…)` takes `type = \"…\"`";

/// The refusal of an identifier in the derives' reserved namespace.
const RESERVED: &str =
  "identifiers beginning with `__fairlane` are reserved for fairlane's derives";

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
    errors.push(syn::Error::new(ident.span(), RESERVED));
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

/// A word's path: identifiers, keywords among them, joined by `::`.
fn word_path(input: ParseStream<'_>) -> syn::Result<Path> {
  let leading_colon: Option<Token![::]> = input.parse()?;
  let mut segments = Punctuated::new();
  segments.push_value(PathSegment::from(input.call(Ident::parse_any)?));
  while input.peek(Token![::]) {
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
    return Err(syn::Error::new(name.span(), RESERVED));
  }
  Ok(ident)
}

/// `crate = "…"`'s path, read as the emitted `use` takes it: identifiers, a raw one among them,
/// joined by `::`, with no generic arguments. A path keyword stands only where Rust takes it:
/// `crate` and `self` first, with no `::` before them, `super` first or after one of those two or
/// another `super`, and `Self` nowhere; each is refused by name where it stands elsewhere. Any
/// other keyword of any edition is refused by name too: the derive cannot know the caller's
/// edition, so a segment such as `async` is written raw, `r#async`, and emitted raw. A segment of
/// the reserved namespace is refused; any other failure is `crate`'s own refusal.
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
      _ if reserved(&segment.ident) => errors.push(syn::Error::new(value.span(), RESERVED)),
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
}

/// The enum's words: `crate = "…"`, and for `#[derive(Routed)]` the lane enum's name. Each word's
/// first occurrence gives its value; a later one is refused as given twice, and its value is still
/// read, and refused where it is no value of the word's.
pub(crate) fn container(attrs: &[Attribute], derive: Derive, errors: &mut Errors) -> Container {
  let mut krate: Option<Path> = None;
  let mut lane: Option<Ident> = None;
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
      let name = lane_word(&word, errors);
      if lanes == 1 {
        lane = name;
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
  }
}

/// The lane enum's name, from a `lane` word in either form: one identifier, which is the name of a
/// type the derive writes beside the message, so neither a path nor generic arguments mean
/// anything. Each refusal quotes the form the declaration used, and goes into `errors`. Every word
/// inside the long form is read, and its `type` checked as it is read.
fn lane_word(word: &Word, errors: &mut Errors) -> Option<Ident> {
  let Rest::List(group) = &word.rest else {
    return match string(word, SHORT).and_then(|value| one_identifier(&value, SHORT)) {
      Ok(name) => Some(name),
      Err(error) => {
        errors.push(error);
        None
      }
    };
  };
  let mut name: Option<Ident> = None;
  let mut types = 0_usize;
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
    } else {
      errors.push(inner.refuse(format!(
        "unknown word `{}` in `lane(…)`: it takes `type = \"…\"`",
        inner.text()
      )));
    }
  }
  if types == 0 {
    errors.push(syn::Error::new_spanned(&word.tokens, LANE_LIST));
  }
  name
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
      if let Some(express) = lane.express {
        if lanes.iter().any(|earlier| earlier.express.is_none()) {
          errors.push(syn::Error::new(
            express,
            "an express lane must come before every lane that is not express",
          ));
        }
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
    scan(field.ty.to_token_stream(), Scan::Kept, errors);
  }
  if let Some((_, discriminant)) = &variant.discriminant {
    scan(discriminant.to_token_stream(), Scan::Kept, errors);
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
  /// Inside a type, a bound or an expression: on a parameter of a function pointer's type.
  Inside,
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
      Self::Inside => format!(
        "`{word}` inside a type, a bound or an expression: a word goes on the enum or on a variant"
      ),
    }
  }

  /// The refusal of an attribute written there that holds no word.
  fn bare(self) -> &'static str {
    match self {
      Self::Field => "a field takes no word: `express` and `name = \"…\"` go on the variant",
      Self::Parameter => "a generic parameter takes no word",
      Self::Inside => {
        "a `#[fairlane]` inside a type, a bound or an expression takes no word: words go on the \
         enum or on a variant"
      }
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
/// refused by its name. Nor may a parameter take a name of the reserved namespace. What each
/// carries, its bounds, its default and a const's type, and the where clause are scanned as a
/// derive copies them onto its impl: see [`Scan::Copied`].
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
      GenericParam::Lifetime(param) => scan(param.bounds.to_token_stream(), Scan::Copied, errors),
      GenericParam::Type(param) => {
        scan(param.bounds.to_token_stream(), Scan::Copied, errors);
        scan(param.default.to_token_stream(), Scan::Copied, errors);
      }
      GenericParam::Const(param) => {
        scan(param.ty.to_token_stream(), Scan::Copied, errors);
        scan(param.default.to_token_stream(), Scan::Copied, errors);
      }
    }
  }
  if let Some(clause) = &generics.where_clause {
    scan(clause.predicates.to_token_stream(), Scan::Copied, errors);
  }
}

/// Where a scan runs, which decides what an attribute met there means.
#[derive(Clone, Copy)]
enum Scan {
  /// A field's type or a discriminant, which stay in the caller's declaration: a `#[fairlane(…)]`
  /// there, as on a parameter of a function pointer's type, is refused word by word, and any other
  /// attribute is the caller's own.
  Kept,
  /// The generics, which a derive copies onto its impl: any attribute there is refused by name, as
  /// it would stand outside the item it is written on, where a derive helper's is out of scope.
  Copied,
}

/// Scans what a derive keeps or copies of the declaration without reading a word from it: for an
/// attribute, which [`Scan`] says what to do with by where the scan runs, and for an identifier of
/// the reserved namespace, refused by name: the namespace is the derives' alone, and a name a
/// derive binds beside the impl could capture it.
///
/// An attribute's arguments and a macro's are opaque: they belong to the attribute and to the
/// macro, so no word is read in them and no name refused there. A macro's own name is read.
fn scan(tokens: TokenStream, kind: Scan, errors: &mut Errors) {
  let trees: Vec<TokenTree> = tokens.into_iter().collect();
  let mut at = 0;
  while at < trees.len() {
    match &trees[at] {
      TokenTree::Punct(punct) if punct.as_char() == '#' => match trees.get(at + 1) {
        Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Bracket => {
          attribute(punct, group, kind, errors);
          at += 2;
          continue;
        }
        _ => {}
      },
      TokenTree::Ident(ident) => {
        not_reserved(ident, errors);
        // A macro's call: its name, `!`, then its arguments in a group.
        let bang =
          matches!(trees.get(at + 1), Some(TokenTree::Punct(next)) if next.as_char() == '!');
        let called = bang && matches!(trees.get(at + 2), Some(TokenTree::Group(_)));
        if called {
          at += 3;
          continue;
        }
      }
      TokenTree::Group(group) => scan(group.stream(), kind, errors),
      TokenTree::Punct(_) | TokenTree::Literal(_) => {}
    }
    at += 1;
  }
}

/// One attribute that a scan meets, `#` and its brackets: see [`Scan`].
fn attribute(pound: &Punct, brackets: &Group, kind: Scan, errors: &mut Errors) {
  let tokens: TokenStream = [
    TokenTree::Punct(pound.clone()),
    TokenTree::Group(brackets.clone()),
  ]
  .into_iter()
  .collect();
  let Ok(attrs) = Attribute::parse_outer.parse2(tokens) else {
    return;
  };
  match kind {
    Scan::Kept => misplaced(&attrs, Place::Inside, errors),
    Scan::Copied => {
      for attr in &attrs {
        errors.push(syn::Error::new_spanned(
          attr,
          format!(
            "`#[{}]` inside the generics: a derive copies them onto its impl, where an attribute \
             would stand outside the item it is written on; remove it",
            path_text(attr.path())
          ),
        ));
      }
    }
  }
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

fn path_text(path: &Path) -> String {
  path
    .segments
    .iter()
    .map(|segment| segment.ident.unraw().to_string())
    .collect::<Vec<_>>()
    .join("::")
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
