//! The two derives. Each reads its input with the shared reader and emits the `impl Lane` with the
//! shared emitter, so a word, a refusal and the lane limit are one piece of code for both.

use proc_macro2::{TokenStream, TokenTree};
use quote::{ToTokens, format_ident, quote};
use syn::{
  Attribute, Data, DeriveInput, GenericParam, Generics, Ident, Meta, Path, Token, ext::IdentExt,
  punctuated::Punctuated,
};

use crate::{
  emit,
  read::{self, Derive, Errors},
};

/// `#[derive(Lane)]`: the `impl fairlane::Lane` for `input`, or every refusal found, combined.
pub(crate) fn lane(input: &DeriveInput) -> syn::Result<TokenStream> {
  let Data::Enum(data) = &input.data else {
    return Err(syn::Error::new_spanned(
      &input.ident,
      "`Lane` can only be derived for an enum",
    ));
  };

  let mut errors = Errors::default();
  read::not_reserved(&input.ident, &mut errors);
  let words = read::container(&input.attrs, Derive::Lane, &mut errors);

  // A where clause alone names no parameter: it goes onto the impl as written.
  if !input.generics.params.is_empty() {
    errors.push(syn::Error::new_spanned(
      &input.generics,
      "`Lane` cannot be derived for an enum with generic parameters",
    ));
  }
  // Each parameter is read all the same, as the routed derive reads it: its words, each refused by
  // its name, and its name.
  read::generics(&input.generics, &mut errors);
  if data.variants.is_empty() {
    errors.push(syn::Error::new_spanned(
      &input.ident,
      "`Lane` needs at least one variant: a vocabulary with no lane makes no channel",
    ));
  }
  let lanes = read::variants(&data.variants, Derive::Lane, &mut errors);
  errors.finish()?;

  let ident = &input.ident;
  // A const panic cannot format the limit, so the message names the count and the cause; the
  // limit itself has one source, the crate's `__private::MAX_LANES`.
  let too_many = format!(
    "`{ident}` has {} lanes, more than a fairlane channel holds (see `Lane::N`)",
    lanes.len()
  );
  Ok(emit::lane_impl(
    &root(words.krate),
    ident,
    input.generics.where_clause.as_ref(),
    &lanes,
    &too_many,
  ))
}

/// `#[derive(Routed)]`: beside the message `input`, the enum of its lanes, one for each variant in
/// their order, with its `impl fairlane::Lane`; and the message's `impl fairlane::Routed`. Or every
/// refusal found, combined.
pub(crate) fn routed(input: &DeriveInput) -> syn::Result<TokenStream> {
  let Data::Enum(data) = &input.data else {
    return Err(syn::Error::new_spanned(
      &input.ident,
      "`Routed` can only be derived for an enum",
    ));
  };

  let mut errors = Errors::default();
  read::not_reserved(&input.ident, &mut errors);
  let words = read::container(&input.attrs, Derive::Routed, &mut errors);
  read::generics(&input.generics, &mut errors);
  if data.variants.is_empty() {
    errors.push(syn::Error::new_spanned(
      &input.ident,
      "`Routed` needs at least one variant: a message with no variant goes to no lane",
    ));
  }
  let lanes = read::variants(&data.variants, Derive::Routed, &mut errors);
  let ident = &input.ident;
  let message = ident.unraw();
  if let Some(clash) = words.lane.as_ref().filter(|lane| lane.unraw() == message) {
    errors.push(syn::Error::new(
      clash.span(),
      format!("`lane` names the lane enum, which cannot take the message's own name `{message}`"),
    ));
  }
  read::shadowing(&input.generics, ident, &mut errors);
  // The lane enum's name, where it is known: the `lane` word's, or the default where no `lane` is
  // given. A `lane` refused leaves it unknown, and the check against it unmade.
  let known = match (&words.lane, words.lane_given) {
    (Some(lane), _) => Some(lane.clone()),
    (None, false) => Some(format_ident!("{}Lane", ident)),
    (None, true) => None,
  };
  if let Some(lane_enum) = &known {
    read::named_like_the_lane_enum(&input.generics, lane_enum, &mut errors);
  }
  errors.finish()?;

  // `format_ident!` keeps the message's span, and leaves a raw prefix out: `r#Type` gives
  // `TypeLane`.
  let lane_enum = words.lane.unwrap_or_else(|| format_ident!("{}Lane", ident));
  let krate = root(words.krate);
  let vis = &input.vis;
  // The lane set is exactly as open as the message, and as visible in the docs.
  let open = input
    .attrs
    .iter()
    .any(|attr| read::is_ident(attr.path(), "non_exhaustive"))
    .then(|| quote!(#[non_exhaustive]));
  let hidden = input
    .attrs
    .iter()
    .any(doc_hidden)
    .then(|| quote!(#[doc(hidden)]));
  let doc = format!(
    "The lanes of [`{message}`]: one for each of its variants, in their order. Written by \
     `#[derive(Routed)]` on [`{message}`]."
  );
  let variants: Vec<&Ident> = lanes.iter().map(|lane| lane.ident).collect();
  let docs: Vec<String> = lanes
    .iter()
    .map(|lane| {
      let express = if lane.express.is_some() {
        " Express."
      } else {
        ""
      };
      format!(
        "The lane of [`{message}::{}`].{express}",
        lane.ident.unraw()
      )
    })
    .collect();
  let count = lanes.len();
  let named = lane_enum.unraw();
  let too_many = format!(
    "`{message}` has {count} variants, so `{named}` would have {count} lanes, more than a \
     fairlane channel holds (see `Lane::N`)"
  );
  // The lane enum has no generic parameter, so it takes no where clause either: the message's
  // can name the message's own parameters.
  let lane_impl = emit::lane_impl(&krate, &lane_enum, None, &lanes, &too_many);
  let Header {
    params,
    arguments,
    where_clause,
  } = header(&input.generics);

  Ok(quote! {
    #[doc = #doc]
    #open
    #hidden
    #[derive(
      ::core::clone::Clone,
      ::core::marker::Copy,
      ::core::cmp::PartialEq,
      ::core::cmp::Eq,
      ::core::hash::Hash,
      ::core::fmt::Debug
    )]
    #vis enum #lane_enum {
      #( #[doc = #docs] #variants, )*
    }

    #lane_impl

    // What the impl reaches from the caller's crate, the trait and the lane enum, is bound here,
    // outside the message's generics, which could otherwise hide it; each under a name of the
    // reserved namespace, which the input cannot take.
    const _: () = {
      use #krate::__private::Routed as __fairlane_Routed;

      type __fairlane_Lane = #lane_enum;

      #[automatically_derived]
      impl #params __fairlane_Routed for #ident #arguments #where_clause {
        type Lane = __fairlane_Lane;

        #[inline]
        fn lane(&self) -> __fairlane_Lane {
          match self {
            #( Self::#variants { .. } => __fairlane_Lane::#variants, )*
          }
        }
      }
    };
  })
}

/// The root of every path a derive emits: `crate = "…"`, else `::fairlane`.
fn root(krate: Option<Path>) -> Path {
  krate.unwrap_or_else(|| syn::parse_quote!(::fairlane))
}

/// The routed impl's header: the parameters it declares, the message's type arguments, and its
/// where clause.
struct Header {
  params: TokenStream,
  arguments: TokenStream,
  where_clause: TokenStream,
}

/// The routed impl's header, from the message's generics, lifetimes first as syn writes them. No
/// attribute of a parameter is carried: each is the message's, and a derive helper's would stand
/// outside its derive's scope here. Bounds are carried, and defaults are not, as an impl takes
/// none. A const parameter goes into the type's arguments in braces: bare, a type of its name in
/// scope would be read in its place.
///
/// The header leaves `single_use_lifetimes` nothing to report, so the derive needs no lint
/// override, which a caller's `forbid` would refuse. A lifetime that no bound and no predicate
/// names, and that has no bound of its own, would be named once, in the message's type: it is
/// written `'_` there and not declared. Every other lifetime is declared bare, its own bounds moved
/// into the where clause, so the header names it at least twice.
fn header(generics: &Generics) -> Header {
  // Every token that can name a lifetime of the message, besides its type: the bounds and the
  // where clause. A default is no part of an impl, and a const parameter's type names no lifetime.
  let mut elsewhere = TokenStream::new();
  for param in &generics.params {
    match param {
      GenericParam::Lifetime(param) => param.bounds.to_tokens(&mut elsewhere),
      GenericParam::Type(param) => param.bounds.to_tokens(&mut elsewhere),
      GenericParam::Const(_) => {}
    }
  }
  let mut predicates: Vec<TokenStream> = Vec::new();
  if let Some(clause) = &generics.where_clause {
    clause.predicates.to_tokens(&mut elsewhere);
    predicates.extend(clause.predicates.iter().map(ToTokens::to_token_stream));
  }

  let mut lifetimes = Vec::new();
  let mut others = Vec::new();
  let mut lifetime_arguments = Vec::new();
  let mut other_arguments = Vec::new();
  for param in &generics.params {
    match param {
      GenericParam::Lifetime(param) => {
        let lifetime = &param.lifetime;
        let bounds = &param.bounds;
        if bounds.is_empty() && !names(elsewhere.clone(), &lifetime.ident) {
          lifetime_arguments.push(quote!('_));
        } else {
          lifetimes.push(quote!(#lifetime));
          lifetime_arguments.push(quote!(#lifetime));
          if !bounds.is_empty() {
            predicates.push(quote!(#lifetime: #bounds));
          }
        }
      }
      GenericParam::Type(param) => {
        let ident = &param.ident;
        let bounds = &param.bounds;
        others.push(if bounds.is_empty() {
          quote!(#ident)
        } else {
          quote!(#ident: #bounds)
        });
        other_arguments.push(quote!(#ident));
      }
      GenericParam::Const(param) => {
        let ident = &param.ident;
        let ty = &param.ty;
        others.push(quote!(const #ident: #ty));
        other_arguments.push(quote!({ #ident }));
      }
    }
  }
  let params: Vec<TokenStream> = lifetimes.into_iter().chain(others).collect();
  let arguments: Vec<TokenStream> = lifetime_arguments
    .into_iter()
    .chain(other_arguments)
    .collect();
  let where_clause = if predicates.is_empty() {
    TokenStream::new()
  } else {
    quote!(where #( #predicates ),*)
  };
  Header {
    params: wrap(&params),
    arguments: wrap(&arguments),
    where_clause,
  }
}

/// Whether `tokens` name the lifetime `'lifetime`: a `'`, then its identifier, written raw or not.
fn names(tokens: TokenStream, lifetime: &Ident) -> bool {
  let mut trees = tokens.into_iter().peekable();
  while let Some(tree) = trees.next() {
    match tree {
      TokenTree::Punct(punct) if punct.as_char() == '\'' => {
        let next = trees.peek();
        if matches!(next, Some(TokenTree::Ident(ident)) if ident.unraw() == lifetime.unraw()) {
          return true;
        }
      }
      TokenTree::Group(group) => {
        if names(group.stream(), lifetime) {
          return true;
        }
      }
      _ => {}
    }
  }
  false
}

/// `<…>` around `items`, or nothing where there are none.
fn wrap(items: &[TokenStream]) -> TokenStream {
  if items.is_empty() {
    TokenStream::new()
  } else {
    quote!(< #( #items ),* >)
  }
}

/// Whether `attr` is `#[doc(hidden)]`, alone or among other doc words, each written raw or not.
fn doc_hidden(attr: &Attribute) -> bool {
  let Meta::List(list) = &attr.meta else {
    return false;
  };
  read::is_ident(&list.path, "doc")
    && list
      .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
      .is_ok_and(|words| {
        words
          .iter()
          .any(|word| read::is_ident(word.path(), "hidden"))
      })
}

#[cfg(test)]
mod tests;
