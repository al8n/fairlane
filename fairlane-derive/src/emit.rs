//! What both derives emit for a lane vocabulary. One emitter serves both, so the two cannot drift.

use proc_macro2::{Literal, TokenStream};
use quote::quote;
use syn::{Ident, Path, WhereClause};

use crate::read::LaneVariant;

/// The `impl Lane` of the enum `ident`, whose variants are `lanes` in their order, and the const
/// assertions that check it at compile time: each variant's discriminant is its index, and there
/// are no more lanes than the crate's limit. `too_many` is the text of the last, which each derive
/// words its own way.
///
/// Every name it binds begins with `__fairlane_`, a namespace the input may not use: a caller's
/// constant beside the enum cannot turn a binding into a pattern. Both items take `lints`, the
/// lint levels of the enum the derive reads.
pub(crate) fn lane_impl(
  krate: &Path,
  ident: &Ident,
  where_clause: Option<&WhereClause>,
  lanes: &[LaneVariant<'_>],
  too_many: &str,
  lints: &[TokenStream],
) -> TokenStream {
  let count = Literal::usize_unsuffixed(lanes.len());
  let indices: Vec<Literal> = (0..lanes.len()).map(Literal::usize_unsuffixed).collect();
  let variants: Vec<&Ident> = lanes.iter().map(|lane| lane.ident).collect();
  let names: Vec<&str> = lanes.iter().map(|lane| lane.name.as_str()).collect();
  let express: Vec<bool> = lanes.iter().map(|lane| lane.express.is_some()).collect();
  let messages: Vec<String> = lanes
    .iter()
    .enumerate()
    .map(|(index, lane)| format!("`{ident}::{}` must have discriminant {index}", lane.ident))
    .collect();

  quote! {
    #( #lints )*
    #[automatically_derived]
    impl #krate::__private::Lane for #ident #where_clause {
      type N = #krate::__private::typenum::U<#count>;

      #[inline]
      fn index(self) -> ::core::primitive::usize {
        self as ::core::primitive::usize
      }

      #[inline]
      fn from_index(__fairlane_index: ::core::primitive::usize) -> ::core::option::Option<Self> {
        match __fairlane_index {
          #( #indices => ::core::option::Option::Some(Self::#variants), )*
          _ => ::core::option::Option::None,
        }
      }

      #[inline]
      fn as_str(self) -> &'static ::core::primitive::str {
        match self {
          #( Self::#variants => #names, )*
        }
      }

      #[inline]
      fn is_express(self) -> ::core::primitive::bool {
        match self {
          #( Self::#variants => #express, )*
        }
      }
    }

    #( #lints )*
    const _: () = {
      #( ::core::assert!(#ident::#variants as ::core::primitive::usize == #indices, #messages); )*
      ::core::assert!(#count <= #krate::__private::MAX_LANES, #too_many);
    };
  }
}
