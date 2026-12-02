//! What both derives read: the enum's words, each variant's, and the refusals of every other word.
//! One reader serves both, so a word means the same and is refused the same in each.

use proc_macro2::Span;
use syn::{
  Attribute, Fields, GenericParam, Generics, Ident, LitStr, Path, Token, Variant, ext::IdentExt,
  meta::ParseNestedMeta, parenthesized, punctuated::Punctuated, spanned::Spanned, token,
};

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

/// The enum's own words.
pub(crate) struct Container {
  /// `crate = "…"`: the root of every path the derive emits.
  pub(crate) krate: Option<Path>,
  /// `lane = "…"`, or `lane(type = "…")`: the name of the lane enum `#[derive(Routed)]` writes.
  pub(crate) lane: Option<Ident>,
}

/// The enum's words: `crate = "…"`, and for `#[derive(Routed)]` the lane enum's name.
pub(crate) fn container(attrs: &[Attribute], derive: Derive, errors: &mut Errors) -> Container {
  let mut krate: Option<Path> = None;
  let mut lane: Option<Ident> = None;
  for attr in fairlane_attrs(attrs) {
    let parsed = attr.parse_nested_meta(|meta| {
      if meta.path.is_ident("crate") {
        if krate.is_some() {
          return Err(meta.error("`crate` is given twice"));
        }
        let value: LitStr = meta.value()?.parse()?;
        krate = Some(value.parse::<Path>().map_err(|_| {
          syn::Error::new(
            value.span(),
            "`crate` takes a path to fairlane, such as \"my_crate::fairlane\"",
          )
        })?);
        Ok(())
      } else if derive == Derive::Routed && meta.path.is_ident("lane") {
        if lane.is_some() {
          return Err(meta.error("`lane` is given twice"));
        }
        lane = Some(lane_word(&meta)?);
        Ok(())
      } else {
        Err(meta.error(format!(
          "unknown word `{}` on the enum: the enum takes {}",
          path_text(&meta.path),
          derive.enum_words()
        )))
      }
    });
    if let Err(error) = parsed {
      errors.push(error);
    }
  }
  Container { krate, lane }
}

/// The lane enum's name, in either form of the word: one identifier, which is the name of a type
/// the derive writes beside the message, so neither a path nor generic arguments mean anything.
/// Each refusal quotes the form the declaration used.
fn lane_word(meta: &ParseNestedMeta<'_>) -> syn::Result<Ident> {
  const SHORT: &str = "`lane = \"…\"` names the lane enum this derive writes: it takes one \
                       identifier, such as `lane = \"Urgency\"`";
  const LONG: &str = "`lane(type = \"…\")` names the lane enum this derive writes: it takes one \
                      identifier, such as `lane(type = \"Urgency\")`";
  if meta.input.peek(token::Paren) {
    // syn reads an empty list as a missing word, and names no word: it is told apart first.
    let empty = {
      let ahead = meta.input.fork();
      let words;
      parenthesized!(words in ahead);
      words.is_empty()
    };
    let mut name: Option<LitStr> = None;
    if empty {
      let words;
      parenthesized!(words in meta.input);
    } else {
      meta.parse_nested_meta(|inner| {
        if inner.path.is_ident("type") {
          if name.is_some() {
            return Err(inner.error("`type` is given twice"));
          }
          name = Some(inner.value()?.parse()?);
          Ok(())
        } else {
          Err(inner.error(format!(
            "unknown word `{}` in `lane(…)`: it takes `type = \"…\"`",
            path_text(&inner.path)
          )))
        }
      })?;
    }
    let name = name.ok_or_else(|| meta.error("`lane(…)` takes `type = \"…\"`"))?;
    one_identifier(&name, LONG)
  } else if meta.input.peek(Token![=]) {
    let name: LitStr = meta.value()?.parse()?;
    one_identifier(&name, SHORT)
  } else {
    Err(meta.error(SHORT))
  }
}

/// `name` as one identifier, a raw one among them, or `refusal` at the literal.
fn one_identifier(name: &LitStr, refusal: &str) -> syn::Result<Ident> {
  name
    .parse::<Ident>()
    .map_err(|_| syn::Error::new(name.span(), refusal))
}

/// One variant, read: its lane.
pub(crate) struct LaneVariant<'a> {
  pub(crate) ident: &'a Ident,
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
  match derive {
    Derive::Lane => {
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
    // A message's fields and discriminant are its own, and nothing reads them. A word written on a
    // field would be inert, so it is refused; the variant's lane stands.
    Derive::Routed => {
      for field in &variant.fields {
        for attr in fairlane_attrs(&field.attrs) {
          errors.push(syn::Error::new_spanned(
            attr,
            "a field takes no word: `express` and `name = \"…\"` go on the variant",
          ));
        }
      }
    }
  }

  let mut express: Option<Span> = None;
  let mut name: Option<LitStr> = None;
  for attr in fairlane_attrs(&variant.attrs) {
    let parsed = attr.parse_nested_meta(|meta| {
      if meta.path.is_ident("express") {
        if express.is_some() {
          return Err(meta.error("`express` is given twice"));
        }
        if !(meta.input.is_empty() || meta.input.peek(Token![,])) {
          return Err(meta.error("`express` takes no value"));
        }
        express = Some(meta.path.span());
        Ok(())
      } else if meta.path.is_ident("name") {
        if name.is_some() {
          return Err(meta.error("`name` is given twice"));
        }
        let value: LitStr = meta.value()?.parse()?;
        if value.value().is_empty() {
          return Err(syn::Error::new(
            value.span(),
            "a lane's name cannot be empty",
          ));
        }
        name = Some(value);
        Ok(())
      } else {
        Err(meta.error(format!(
          "unknown word `{}` on a variant: a variant takes `express` and `name = \"…\"`",
          path_text(&meta.path)
        )))
      }
    });
    if let Err(error) = parsed {
      errors.push(error);
      fine = false;
    }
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
      name,
      name_span,
      express,
    }
  })
}

/// A message's generic parameters take no word: one written there would be inert, so it is
/// refused.
pub(crate) fn generics(generics: &Generics, errors: &mut Errors) {
  for param in &generics.params {
    let attrs = match param {
      GenericParam::Lifetime(param) => &param.attrs,
      GenericParam::Type(param) => &param.attrs,
      GenericParam::Const(param) => &param.attrs,
    };
    for attr in fairlane_attrs(attrs) {
      errors.push(syn::Error::new_spanned(
        attr,
        "a generic parameter takes no word",
      ));
    }
  }
}

fn fairlane_attrs(attrs: &[Attribute]) -> impl Iterator<Item = &Attribute> {
  attrs.iter().filter(|attr| attr.path().is_ident("fairlane"))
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
