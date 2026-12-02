//! The two derives. Each reads its input with the shared reader and emits the `impl Lane` with the
//! shared emitter, so a word, a refusal and the lane limit are one piece of code for both.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{
  Attribute, Data, DeriveInput, Ident, Meta, Path, Token, ext::IdentExt, punctuated::Punctuated,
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
  let words = read::container(&input.attrs, Derive::Lane, &mut errors);

  // A where clause alone names no parameter: it goes onto the impl as written.
  if !input.generics.params.is_empty() {
    errors.push(syn::Error::new_spanned(
      &input.generics,
      "`Lane` cannot be derived for an enum with generic parameters",
    ));
  }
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
  let words = read::container(&input.attrs, Derive::Routed, &mut errors);
  read::generics(&input.generics, &mut errors);
  if data.variants.is_empty() {
    errors.push(syn::Error::new_spanned(
      &input.ident,
      "`Routed` needs at least one variant: a message with no variant goes to no lane",
    ));
  }
  let lanes = read::variants(&data.variants, Derive::Routed, &mut errors);
  let message = input.ident.unraw();
  if let Some(clash) = words.lane.as_ref().filter(|lane| lane.unraw() == message) {
    errors.push(syn::Error::new(
      clash.span(),
      format!("`lane` names the lane enum, which cannot take the message's own name `{message}`"),
    ));
  }
  errors.finish()?;

  let ident = &input.ident;
  let krate = root(words.krate);
  // `format_ident!` keeps the message's span, and leaves a raw prefix out: `r#Type` gives
  // `TypeLane`.
  let lane_enum = words.lane.unwrap_or_else(|| format_ident!("{}Lane", ident));
  let vis = &input.vis;
  // The lane set is exactly as open as the message, and as visible in the docs.
  let open = input
    .attrs
    .iter()
    .any(|attr| attr.path().is_ident("non_exhaustive"))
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
  let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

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

    // The message's lifetimes are its own tokens: one that its type names once is named once in
    // this header too, which the caller's `single_use_lifetimes` would report.
    #[automatically_derived]
    #[allow(single_use_lifetimes)]
    impl #impl_generics #krate::__private::Routed for #ident #ty_generics #where_clause {
      type Lane = #lane_enum;

      #[inline]
      fn lane(&self) -> #lane_enum {
        match self {
          #( Self::#variants { .. } => #lane_enum::#variants, )*
        }
      }
    }
  })
}

/// The root of every path a derive emits: `crate = "…"`, else `::fairlane`.
fn root(krate: Option<Path>) -> Path {
  krate.unwrap_or_else(|| syn::parse_quote!(::fairlane))
}

/// Whether `attr` is `#[doc(hidden)]`, alone or among other doc words.
fn doc_hidden(attr: &Attribute) -> bool {
  let Meta::List(list) = &attr.meta else {
    return false;
  };
  list.path.is_ident("doc")
    && list
      .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
      .is_ok_and(|words| words.iter().any(|word| word.path().is_ident("hidden")))
}

#[cfg(test)]
mod tests;
