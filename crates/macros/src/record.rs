use proc_macro2::TokenStream;
use quote::{format_ident, quote, quote_spanned};
use syn::ext::IdentExt;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{
    Error, Expr, Fields, Ident, ItemStruct, LitInt, LitStr, Result, Token, Type, parenthesized, parse_quote,
};

const MAX_ARRAYS: usize = 8;

#[derive(Clone, Copy, PartialEq)]
pub enum Kind {
    Message,
    Symbol,
}

/// `levels: BookLevel`
struct Array {
    name: Ident,
    elem: Type,
}

impl Parse for Array {
    fn parse(input: ParseStream) -> Result<Self> {
        let name = input.parse()?;
        input.parse::<Token![:]>()?;
        Ok(Self { name, elem: input.parse()? })
    }
}

/// `"md.Book", version = 1, arrays(levels: BookLevel)`
pub struct Args {
    name: LitStr,
    version: LitInt,
    arrays: Vec<Array>,
    own_identity: Option<Ident>,
    inherit_arrays: Option<Ident>,
    upgrade: Option<Ident>,
}

impl Parse for Args {
    fn parse(input: ParseStream) -> Result<Self> {
        let name: LitStr = input.parse()?;
        if name.value().is_empty() {
            return Err(Error::new(name.span(), "a record type has a name"));
        }
        let mut version = None;
        let mut arrays = Vec::new();
        let mut own_identity = None;
        let mut inherit_arrays = None;
        let mut upgrade = None;
        while !input.is_empty() {
            input.parse::<Token![,]>()?;
            if input.is_empty() {
                break;
            }
            let key: Ident = input.parse()?;
            match key.to_string().as_str() {
                "version" => {
                    input.parse::<Token![=]>()?;
                    let value: LitInt = input.parse()?;
                    if value.base10_parse::<u32>()? == 0 {
                        return Err(Error::new(value.span(), "versions start at 1"));
                    }
                    version = Some(value);
                }
                "arrays" => {
                    let content;
                    parenthesized!(content in input);
                    arrays =
                        Punctuated::<Array, Token![,]>::parse_terminated(&content)?.into_iter().collect();
                    if arrays.is_empty() || arrays.len() > MAX_ARRAYS {
                        return Err(Error::new(key.span(), "a record has 1 to 8 arrays"));
                    }
                }
                "own_identity" => own_identity = Some(key),
                "inherit_arrays" => inherit_arrays = Some(key),
                "upgrade" => upgrade = Some(key),
                _ => {
                    return Err(Error::new(
                        key.span(),
                        "expected version = N, arrays(name: Type, ...), own_identity, inherit_arrays or upgrade",
                    ));
                }
            }
        }
        let version = version.ok_or_else(|| Error::new(name.span(), "give the version: version = 1"))?;
        Ok(Self { name, version, arrays, own_identity, inherit_arrays, upgrade })
    }
}

/// The struct as plain data
pub fn plain_data(item: &ItemStruct) -> TokenStream {
    quote! {
        #[repr(C)]
        #[derive(Clone, Copy, ::nodenative::__private::bytemuck::Pod, ::nodenative::__private::bytemuck::Zeroable)]
        #[bytemuck(crate = "::nodenative::__private::bytemuck")]
        #item
    }
}

/// The kinds of values that a field attribute gives
const FIELD_ATTRIBUTES: [&str; 3] = ["text", "timestamp", "duration"];

/// Takes `#[default(...)]` off a field: its expression
fn take_default(field: &mut syn::Field) -> Result<Option<Expr>> {
    let mut default = None;
    let mut error = None;
    field.attrs.retain(|attr| {
        if !attr.path().is_ident("default") {
            return true;
        }
        if default.is_some() {
            error = Some(Error::new_spanned(attr, "one #[default(...)] for a field"));
        } else {
            match attr.parse_args::<Expr>() {
                Ok(value) => default = Some(value),
                Err(_) => {
                    error = Some(Error::new_spanned(attr, "give the default of the field: #[default(1)]"))
                }
            }
        }
        false
    });
    error.map_or(Ok(default), Err)
}

/// Takes `#[text]`, `#[timestamp]`, `#[duration]` and `#[default(...)]` off the fields, and gives the type of the
/// struct as a field: an associated constant `__FIELDS` with those that have a text form (all but those whose name
/// starts with `_`), and `TextForm`. With the constant `DEFAULT`, the struct with the defaults of its fields, which
/// only a symbol (`defaults: false`) can't set.
pub fn text_form(item: &mut ItemStruct, defaults: bool) -> Result<TokenStream> {
    let ty = item.ident.clone();
    let vis = item.vis.clone();
    let Fields::Named(fields) = &mut item.fields else {
        return Err(Error::new_spanned(&*item, "a record has named fields"));
    };
    let mut list = Vec::new();
    let mut set = Vec::new();
    for field in &mut fields.named {
        let ident = field.ident.clone().expect("named fields");
        if let Some(value) = take_default(field)? {
            if !defaults {
                return Err(Error::new_spanned(
                    value,
                    "the fields of a symbol have no default: those that its table hasn't filled are 0",
                ));
            }
            set.push(quote_spanned!(value.span()=> __default.#ident = #value;));
        }
        let mut kind = None;
        let mut error = None;
        field.attrs.retain(|attr| {
            let Some(name) = FIELD_ATTRIBUTES.into_iter().find(|name| attr.path().is_ident(name)) else {
                return true;
            };
            if kind.is_some() {
                error = Some(Error::new_spanned(attr, "one of #[text], #[timestamp] or #[duration]"));
            } else if let Err(wrong) = attr.meta.require_path_only() {
                error = Some(wrong);
            }
            kind = Some(format_ident!("{name}", span = attr.span()));
            false
        });
        if let Some(error) = error {
            return Err(error);
        }
        let name = ident.unraw().to_string();
        if name.starts_with('_') {
            if let Some(kind) = kind {
                return Err(Error::new(kind.span(), "a field whose name starts with _ has no text form"));
            }
            continue;
        }
        let field_ty = &field.ty;
        let mut value = quote_spanned! {field_ty.span()=>
            ::nodenative::Field::of::<#field_ty>(#name, ::core::mem::offset_of!(#ty, #ident))
        };
        if let Some(kind) = kind {
            value = quote_spanned!(kind.span()=> #value.#kind());
        }
        list.push(value);
    }
    let name = ty.to_string();
    let zeroes = quote! {
        ::nodenative::__private::from_bytes(
            ::nodenative::__private::defaults::<{ ::core::mem::size_of::<Self>() }>(Self::__FIELD_LIST),
        )
    };
    let default = if set.is_empty() {
        zeroes
    } else {
        // A name that the expressions of the defaults don't use
        quote! {{
            let mut __default: Self = #zeroes;
            #(#set)*
            __default
        }}
    };
    let doc = format!(
        "`{ty}` with the defaults of its fields: those of `#[default(...)]`, `SymbolId::UNDEFINED` in a `SymbolIdOf`, \
         else 0. A message converted from an older version gets them in the fields that the older version doesn't \
         have. `{ty} {{ ..., ..{ty}::DEFAULT }}` gives them to the fields it doesn't set."
    );
    Ok(quote! {
        #[allow(dead_code)]
        impl #ty {
            const __FIELD_LIST: &'static [::nodenative::Field] = &[#(#list),*];
            #[doc = #doc]
            #vis const DEFAULT: Self = #default;
            const __DEFAULT_BYTES: [u8; ::core::mem::size_of::<Self>()] =
                ::nodenative::__private::to_bytes(Self::DEFAULT);
            const __FIELDS: &'static ::nodenative::Fields = &::nodenative::Fields {
                name: #name,
                fields: Self::__FIELD_LIST,
                defaults: ::nodenative::__private::nonzero(&Self::__DEFAULT_BYTES),
            };
        }
        impl ::nodenative::TextForm for #ty {
            const FIELD: ::nodenative::Field = ::nodenative::Field::record::<Self>(Self::__FIELDS);
        }
    })
}

/// Takes `#[parent]` off the first field, and gives the field's name and type
fn take_parent(item: &mut ItemStruct) -> Result<Option<(Ident, Type)>> {
    let mut parent = None;
    for (index, field) in item.fields.iter_mut().enumerate() {
        let Some(at) = field.attrs.iter().position(|attr| attr.path().is_ident("parent")) else { continue };
        let attr = field.attrs.remove(at);
        if index != 0 {
            return Err(Error::new_spanned(attr, "the parent is the first field"));
        }
        parent = field.ident.clone().map(|name| (name, field.ty.clone()));
    }
    Ok(parent)
}

pub fn expand(kind: Kind, args: Args, mut item: ItemStruct) -> Result<TokenStream> {
    if !item.generics.params.is_empty() {
        return Err(Error::new_spanned(&item.generics, "a record type has no generics"));
    }
    let parent = if kind == Kind::Symbol { take_parent(&mut item)? } else { None };
    let text = text_form(&mut item, kind == Kind::Message)?;
    for (option, what) in [(&args.own_identity, "own_identity"), (&args.inherit_arrays, "inherit_arrays")] {
        if let Some(option) = option
            && parent.is_none()
        {
            return Err(Error::new(option.span(), format!("{what} is for a symbol with a #[parent]")));
        }
    }
    if let Some(option) = &args.inherit_arrays
        && !args.arrays.is_empty()
    {
        return Err(Error::new(option.span(), "only one type of a hierarchy declares arrays"));
    }
    if let Some(option) = &args.upgrade
        && kind == Kind::Symbol
    {
        return Err(Error::new(option.span(), "upgrade is for a message: symbols are read in any version"));
    }

    let Fields::Named(fields) = &mut item.fields else {
        return Err(Error::new_spanned(&item, "a record has named fields"));
    };
    let count = args.arrays.len();
    if count > 0 {
        // First in a message, after the parent in a symbol: at the same place in all versions of the type
        let at = usize::from(parent.is_some());
        let dims: syn::Field = parse_quote!(__dims: [::nodenative::Dim; #count]);
        fields.named.insert(at, dims);
    }

    let ty = &item.ident;
    let vis = &item.vis;
    let Args { name, version, arrays, .. } = &args;
    let array_names: Vec<String> = arrays.iter().map(|array| array.name.to_string()).collect();
    let elems: Vec<&Type> = arrays.iter().map(|array| &array.elem).collect();

    let mut info =
        quote!(::nodenative::RecordInfo::of::<#ty>(#name, #version).with_fields(#ty::__FIELDS.fields));
    if count > 0 {
        info = quote! {
            #info.with_arrays(
                ::core::mem::offset_of!(#ty, __dims),
                &[#(::nodenative::ArrayInfo::of::<#elems>(#array_names)),*],
            )
        };
    }
    if kind == Kind::Message {
        info = quote!(#info.with_defaults(#ty::__FIELDS.defaults));
    }
    if args.upgrade.is_some() {
        // A safe call of the struct's own upgrade(), with the record or the Flex of its bytes: they are checked
        let record = if count == 0 {
            quote!(::nodenative::__private::bytemuck::from_bytes_mut(&mut record[..::core::mem::size_of::<#ty>()]))
        } else {
            quote!(::nodenative::Flex::<#ty>::from_bytes_mut(record))
        };
        info = quote! {
            #info.with_upgrade({
                fn upgrade(record: &mut [u8], from_version: u32) {
                    <#ty>::upgrade(#record, from_version)
                }
                upgrade
            })
        };
    }
    if kind == Kind::Symbol {
        if let Some((_, parent)) = &parent {
            let parent_info = quote!(<#parent as ::nodenative::SymbolHeader>::HEADER_INFO);
            if args.inherit_arrays.is_some() {
                info = quote!(#info.with_arrays(#parent_info.dims_offset as usize, #parent_info.arrays));
            }
            info = quote!(#info.with_parent(#parent_info));
        }
        info = quote!(#info.with_identity(
            <#ty as ::nodenative::SymbolHeader>::IDENTITY,
            ::nodenative::SymbolKey::of::<#ty>(),
        ));
    }

    let data = plain_data(&item);
    let mut out = quote! {
        #data
        #text
        // The checks of the layout run when the struct is compiled, not when it is first used
        const _: () = { let _ = <#ty as ::nodenative::__private::Layout>::INFO; };
        impl ::nodenative::__private::Layout for #ty {
            const INFO: &'static ::nodenative::RecordInfo = &#info;
        }
    };

    if count == 0 && args.inherit_arrays.is_none() {
        let marker = match kind {
            Kind::Message => quote!(Message),
            Kind::Symbol => quote!(Symbol),
        };
        out.extend(quote! {
            // SAFETY: plain data (Pod) described by its own INFO
            unsafe impl ::nodenative::Record for #ty {
                type Header = Self;
                const INFO: &'static ::nodenative::RecordInfo = <Self as ::nodenative::__private::Layout>::INFO;
                #[inline(always)]
                fn header(&self) -> &Self { self }
                #[inline(always)]
                fn raw(&self) -> ::nodenative::RawRecord<'_> { ::nodenative::RawRecord::of_fixed(self) }
                #[inline(always)]
                unsafe fn from_raw(raw: ::nodenative::RawRecord<'_>) -> &Self {
                    // SAFETY: the caller promises a record that reads as Self
                    unsafe { raw.as_fixed() }
                }
                #[inline(always)]
                unsafe fn from_raw_mut<'a>(ptr: *mut u8, _len: usize) -> &'a mut Self {
                    // SAFETY: as above, and the caller has the only access
                    unsafe { &mut *ptr.cast::<Self>() }
                }
                fn bytes_mut(&mut self) -> &mut [u8] {
                    ::nodenative::__private::bytemuck::bytes_of_mut(self)
                }
            }
            impl ::nodenative::#marker for #ty {}
        });
    } else {
        let marker = match kind {
            Kind::Message => quote!(MessageHeader),
            Kind::Symbol => quote!(SymbolArrays),
        };
        let owner = match (&args.inherit_arrays, &parent) {
            (Some(_), Some((_, parent))) => quote!(<#parent as ::nodenative::ArrayHeader>::Owner),
            _ => quote!(Self),
        };
        out.extend(quote! {
            // SAFETY: plain data (Pod), whose INFO says where its descriptors are
            unsafe impl ::nodenative::ArrayHeader for #ty {
                type Owner = #owner;
                const INFO: &'static ::nodenative::RecordInfo = <Self as ::nodenative::__private::Layout>::INFO;
            }
            impl ::nodenative::#marker for #ty {}
        });
        let keys = arrays.iter().enumerate().map(|(index, array)| {
            let key = format_ident!("{}", array.name.to_string().to_uppercase(), span = array.name.span());
            let elem = &array.elem;
            let doc = format!("The array `{}`: `record.array({ty}::{key})`", array.name);
            quote! {
                #[doc = #doc]
                pub const #key: ::nodenative::ArrayKey<#ty, #elem> = ::nodenative::ArrayKey::new(#index);
            }
        });
        let boxed = (count > 0).then(|| {
            let names = arrays.iter().map(|array| &array.name).collect::<Vec<_>>();
            quote! {
                /// An empty record with these capacities, one for each array
                #vis fn boxed(#(#names: u32),*) -> ::std::boxed::Box<::nodenative::Flex<Self>> {
                    ::nodenative::Flex::boxed(&[#(#names),*])
                }
            }
        });
        out.extend(quote! {
            #[allow(dead_code)]
            impl #ty {
                #(#keys)*
                #boxed
            }
        });
    }

    if kind == Kind::Symbol {
        let (identity_ty, identity_id, identity) = match &parent {
            Some((field, parent)) if args.own_identity.is_none() => (
                quote!(<#parent as ::nodenative::SymbolHeader>::Identity),
                quote!(<#parent as ::nodenative::SymbolHeader>::IDENTITY),
                quote!(::nodenative::SymbolHeader::identity(&self.#field)),
            ),
            _ => (quote!(Self), quote!(::nodenative::RecordId::of(#name)), quote!(self)),
        };
        out.extend(quote! {
            impl ::nodenative::SymbolHeader for #ty {
                type Identity = #identity_ty;
                const IDENTITY: ::nodenative::RecordId = #identity_id;
                const HEADER_INFO: &'static ::nodenative::RecordInfo = <Self as ::nodenative::__private::Layout>::INFO;
                #[inline(always)]
                fn identity(&self) -> &Self::Identity { #identity }
            }
        });
    }
    Ok(out)
}
