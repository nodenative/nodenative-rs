//! The attribute macros of nodenative: `#[message]`, `#[symbol]` and `#[element]`.
//!
//! They make a struct plain data (`#[repr(C)]`, `Copy`, [`bytemuck::Pod`](https://docs.rs/bytemuck)) and describe its
//! layout in a `RecordInfo`. `Pod` refuses a struct with padding bytes, so padding fields are explicit, and the layout
//! is the same in every process.
//!
//! They describe its fields too, for the text forms of records (`doc/text.md`): all but those whose name starts with
//! `_`. A field attribute says what an integer or bytes hold: `#[text]` on a `[u8; N]`, `#[timestamp]` (nanoseconds
//! since 1970) or `#[duration]` (nanoseconds) on an `i64`.
//!
//! Each struct gets the constant `DEFAULT`: the defaults of its fields, which a message converted from an older version
//! gets in the fields that the older version doesn't have. `#[default(1)]` gives a field of a message or an element
//! its default; a `SymbolIdOf` has `SymbolId::UNDEFINED`, a struct the defaults of its own fields, the others 0.

mod record;

use proc_macro::TokenStream;
use syn::{ItemStruct, parse_macro_input};

/// Declares a message: `#[message("trading.Order", version = 1)]`.
///
/// With arrays, `#[message("md.Book", version = 1, arrays(levels: BookLevel, trades: TradeItem))]`, the struct gets
/// the descriptors of its arrays as its first field, a key for each array (`BookMsg::LEVELS`) and
/// `BookMsg::boxed(levels, trades)`. It is then the header of a `Flex<BookMsg>`, which is the message.
///
/// A field that an older version doesn't have gets its default after a copy from it: `#[default(1)]`, else 0. A newer
/// version with `upgrade` computes those that a default can't say, after the copy:
/// `#[message("trading.Order", version = 2, upgrade)]` calls the struct's `fn upgrade(&mut self, from_version: u32)`,
/// or `fn upgrade(record: &mut Flex<Self>, from_version: u32)` for a message with arrays, which are then in place.
#[proc_macro_attribute]
pub fn message(args: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(args as record::Args);
    let item = parse_macro_input!(item as ItemStruct);
    record::expand(record::Kind::Message, args, item).unwrap_or_else(syn::Error::into_compile_error).into()
}

/// Declares a symbol: `#[symbol("equity.Stock", version = 1)]`.
///
/// A symbol adds attributes to the parent in its first field, marked with `#[parent]`, and has the identity of the
/// parent. A symbol without parent implements `Eq` and `Hash`, which tell symbols apart; `own_identity` does the same
/// for a symbol with a parent. `arrays(...)` works as in `#[message]`; a symbol whose parent has arrays says
/// `inherit_arrays`.
#[proc_macro_attribute]
pub fn symbol(args: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(args as record::Args);
    let item = parse_macro_input!(item as ItemStruct);
    record::expand(record::Kind::Symbol, args, item).unwrap_or_else(syn::Error::into_compile_error).into()
}

/// Declares the element of an array of a message or symbol: plain data, `#[repr(C)]`, `Copy` and `Pod`.
#[proc_macro_attribute]
pub fn element(args: TokenStream, item: TokenStream) -> TokenStream {
    let _ = parse_macro_input!(args as syn::parse::Nothing);
    let mut item = parse_macro_input!(item as ItemStruct);
    match record::text_form(&mut item, true) {
        Ok(text) => {
            let ty = &item.ident;
            let data = record::plain_data(&item);
            quote::quote! {
                #data
                #text
                // The checks of the fields run when the struct is compiled, not when it is first used
                const _: () = { let _ = <#ty as ::nodenative::TextForm>::FIELD; };
            }
            .into()
        }
        Err(error) => error.into_compile_error().into(),
    }
}
