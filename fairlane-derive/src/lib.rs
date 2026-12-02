//! `#[derive(Lane)]` and `#[derive(Routed)]` for [fairlane](https://docs.rs/fairlane). Use them
//! through fairlane's `derive` feature, which re-exports each beside its trait; fairlane's
//! documentation of each lists its words and refusals.

use proc_macro::TokenStream;
use syn::{DeriveInput, parse_macro_input};

mod emit;
mod expand;
mod read;

/// Implements `fairlane::Lane` for a fieldless enum. See fairlane's documentation.
#[proc_macro_derive(Lane, attributes(fairlane))]
pub fn derive_lane(input: TokenStream) -> TokenStream {
  let input = parse_macro_input!(input as DeriveInput);
  expand::lane(&input)
    .unwrap_or_else(syn::Error::into_compile_error)
    .into()
}

/// Writes the enum of a message enum's lanes beside it, and implements `fairlane::Routed` for the
/// message. See fairlane's documentation.
#[proc_macro_derive(Routed, attributes(fairlane))]
pub fn derive_routed(input: TokenStream) -> TokenStream {
  let input = parse_macro_input!(input as DeriveInput);
  expand::routed(&input)
    .unwrap_or_else(syn::Error::into_compile_error)
    .into()
}
