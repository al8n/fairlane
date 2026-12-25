//! The two derives. Each reads its input with the shared reader and emits the `impl Lane` with the
//! shared emitter, so a word, a refusal and the lane limit are one piece of code for both.

use proc_macro2::TokenStream;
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
  if let Some(krate) = &words.krate {
    read::crate_named_like(
      krate,
      &input.ident,
      "the name of the enum this derive is on",
      &mut errors,
    );
  }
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
    &lint_levels(&input.attrs),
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
  if let Some(krate) = &words.krate {
    read::crate_named_like(
      krate,
      ident,
      "the name of the message this derive is on",
      &mut errors,
    );
  }
  // The lane enum's name, where it is known: the `lane` word's, or the default where no `lane` is
  // given. A `lane` refused leaves it unknown, and the check against it unmade.
  let known = match (&words.lane, words.lane_given) {
    (Some(lane), _) => Some(lane.clone()),
    (None, false) => Some(format_ident!("{}Lane", ident)),
    (None, true) => None,
  };
  if let Some(lane_enum) = &known {
    read::named_like_the_lane_enum(&input.generics, lane_enum, &mut errors);
    if let Some(krate) = &words.krate
      && lane_enum.unraw() != message
    {
      read::crate_named_like(
        krate,
        lane_enum,
        "the name of the lane enum this derive writes",
        &mut errors,
      );
    }
  }
  errors.finish()?;

  // `format_ident!` keeps the message's span, and so its edition, and leaves a raw prefix out:
  // `r#Type` gives `TypeLane`.
  let lane_enum = words.lane.unwrap_or_else(|| format_ident!("{}Lane", ident));
  let extra_derives = words.derives;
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
  let lints = lint_levels(&input.attrs);
  // Each lane takes its variant's own lint levels too.
  let lane_lints: Vec<TokenStream> = lanes
    .iter()
    .map(|lane| {
      let lints = lint_levels(lane.attrs);
      quote!(#( #lints )*)
    })
    .collect();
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
  let lane_impl = emit::lane_impl(&krate, &lane_enum, None, &lanes, &too_many, &lints);
  let Header {
    params,
    arguments,
    where_clause,
  } = header(&input.generics);

  Ok(quote! {
    #[doc = #doc]
    #open
    #hidden
    #( #lints )*
    #[derive(
      ::core::clone::Clone,
      ::core::marker::Copy,
      ::core::cmp::PartialEq,
      ::core::cmp::Eq,
      ::core::hash::Hash,
      ::core::fmt::Debug
      #( , #extra_derives )*
    )]
    #vis enum #lane_enum {
      #( #[doc = #docs] #lane_lints #variants, )*
    }

    #lane_impl

    // What the impl reaches from the caller's crate, fairlane's private module and the lane enum,
    // is bound here, outside the message's generics, which could otherwise hide it, each under a
    // name of the reserved namespace. The module is bound, never a trait: an imported trait would
    // bring its methods into scope over the where clause the impl copies.
    #( #lints )*
    const _: () = {
      use #krate::__private as __fairlane_private;

      type __fairlane_Lane = #lane_enum;

      #[automatically_derived]
      impl #params __fairlane_private::Routed for #ident #arguments #where_clause {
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

/// The routed impl's header, from the message's generics, lifetimes first as syn writes them. Of a
/// parameter's attributes only its lint levels are carried, so its own allowance covers the impl's
/// parameter; a derive helper's would stand outside its derive's scope here. Bounds are carried,
/// and defaults are not, as an impl takes none. A const parameter goes into the type's arguments
/// in braces: bare, a type of its name in scope would be read in its place.
///
/// Every lifetime is named as the message declares it, with its bounds, and none is elided: a
/// bound may name one where the derive cannot see, as through a macro. Each also gets a `'a: 'a`
/// predicate, so the header names it at least twice: `single_use_lifetimes` has nothing to report,
/// and the derive needs no lint override, which a caller's `forbid` would refuse.
fn header(generics: &Generics) -> Header {
  let mut predicates: Vec<TokenStream> = Vec::new();
  if let Some(clause) = &generics.where_clause {
    predicates.extend(clause.predicates.iter().map(ToTokens::to_token_stream));
  }

  let mut lifetimes = Vec::new();
  let mut others = Vec::new();
  let mut lifetime_arguments = Vec::new();
  let mut other_arguments = Vec::new();
  for param in &generics.params {
    match param {
      GenericParam::Lifetime(param) => {
        let lints = lint_levels(&param.attrs);
        let lifetime = &param.lifetime;
        let bounds = &param.bounds;
        lifetimes.push(if bounds.is_empty() {
          quote!(#( #lints )* #lifetime)
        } else {
          quote!(#( #lints )* #lifetime: #bounds)
        });
        lifetime_arguments.push(quote!(#lifetime));
        predicates.push(quote!(#lifetime: #lifetime));
      }
      GenericParam::Type(param) => {
        let lints = lint_levels(&param.attrs);
        let ident = &param.ident;
        let bounds = &param.bounds;
        others.push(if bounds.is_empty() {
          quote!(#( #lints )* #ident)
        } else {
          quote!(#( #lints )* #ident: #bounds)
        });
        other_arguments.push(quote!(#ident));
      }
      GenericParam::Const(param) => {
        let lints = lint_levels(&param.attrs);
        let ident = &param.ident;
        let ty = &param.ty;
        others.push(quote!(#( #lints )* const #ident: #ty));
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

/// `<…>` around `items`, or nothing where there are none.
fn wrap(items: &[TokenStream]) -> TokenStream {
  if items.is_empty() {
    TokenStream::new()
  } else {
    quote!(< #( #items ),* >)
  }
}

/// A declaration's lint levels, for what a derive writes from it: the enum's for every item beside
/// it, a variant's for its lane, a parameter's for the impl's. The names a derive writes keep the
/// caller's spans, and so the caller's edition, so a naming lint reaches them as it does the
/// declaration: its allowance covers them too. `expect` is copied as `allow`: an expectation the
/// declaration meets may go unmet on what the derive writes.
fn lint_levels(attrs: &[Attribute]) -> Vec<TokenStream> {
  attrs
    .iter()
    .filter_map(|attr| {
      let path = attr.path();
      if read::is_ident(path, "expect") {
        let Meta::List(list) = &attr.meta else {
          return None;
        };
        let tokens = &list.tokens;
        Some(quote!(#[allow(#tokens)]))
      } else if ["allow", "warn", "deny", "forbid"]
        .into_iter()
        .any(|level| read::is_ident(path, level))
      {
        Some(quote!(#attr))
      } else {
        None
      }
    })
    .collect()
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
