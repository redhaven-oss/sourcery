//! Internal to `redhaven-sourcery`, and not for direct use. An application adds `redhaven-sourcery`,
//! and it brings this crate with it.
//!
//! The macros of `redhaven-sourcery`: the derives `Event` for an event and `EventSet` for the
//! events of an aggregate, and the attributes `projector` and `reactor` for the handler of a
//! projector and of a reactor.
//!
//! The crate reads and writes Rust syntax, and knows nothing of events or of the framework. So the
//! compiler keeps the rest of `redhaven-sourcery` out of it. The code that the macros write names
//! `redhaven_sourcery`, and compiles in the application.

#![warn(
    missing_docs,
    unreachable_pub,
    clippy::allow_attributes,
    clippy::dbg_macro,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::let_underscore_must_use,
    clippy::panic,
    clippy::print_stderr,
    clippy::print_stdout,
    clippy::todo,
    clippy::unimplemented,
    clippy::unwrap_used
)]

use proc_macro::TokenStream;
use proc_macro2::TokenStream as Tokens;
use quote::{ToTokens, quote, quote_spanned};
use syn::parse::{Parse, ParseStream, Parser};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{
    Data, DeriveInput, Fields, FnArg, Ident, ItemFn, LitInt, LitStr, Path, ReturnType, Token, Type,
    Variant,
};

const TAKES_NAME: &str = "`#[event]` takes the stored name of the event, as in \
                          `#[event(name = \"order.placed\")]`, and the struct of its older shape \
                          when the event has one, as in `#[event(name = \"order.placed\", from = \
                          OrderPlacedV1)]`. It also takes the function that blanks the values of \
                          a person in its stored events, as in `#[event(name = \"order.placed\", \
                          redact = redact_placed)]`";

const HIGHEST_REVISION: i32 = 999_999_999;
const LONGEST_NAME: usize = 128;

/// Implements `redhaven_sourcery::Event` for the struct of an event.
///
/// The struct takes its stored name in `#[event(name = "order.placed")]`. The name is required,
/// and it has 1 to 128 characters. The stored name never comes from the name of the struct or
/// from its path. One stored name names one type, so an event has no generic parameters.
///
/// A struct that changed its shape names the struct of its older shape, as in
/// `#[event(name = "order.placed", from = OrderPlacedV1)]`. The older struct is an event with the
/// same stored name, and the event has a `From` of it.
///
/// `#[event(name = "order.placed", redact = redact_placed)]` adds the function to the program. An
/// erasure of a person runs it on the stored events of the struct's shape. It is a
/// `fn(person: &str, payload: &mut serde_json::Value)`.
#[proc_macro_derive(Event, attributes(event))]
pub fn derive_event(input: TokenStream) -> TokenStream {
    expand(event_of(input.into()))
}

/// Implements `redhaven_sourcery::EventSet` for the enum of the events of an aggregate. For each
/// variant, it implements `From<E>` for the enum, where `E` is the event struct of the variant.
///
/// Each variant holds one event struct, as in `Placed(OrderPlaced)`. Two events of one set with
/// the same stored name don't compile. The set writes the payload of each event as JSON, and
/// reads it back by the event's stored name.
#[proc_macro_derive(EventSet)]
pub fn derive_event_set(input: TokenStream) -> TokenStream {
    expand(event_set_of(input.into()))
}

/// Makes an `async fn` the handler of a projector, and adds the projector to the program.
///
/// The projector takes its stored name in `#[projector(name = "sales")]`. The name is required,
/// and it has 1 to 128 characters. The function takes an event set of the events that the
/// projector handles, then a `&redhaven_sourcery::Recorded`, and returns `laravel::Result<()>`.
/// It may have lifetime parameters, and no other generic parameter. It is outside each `impl`:
/// an `impl` holds no item that adds the projector to the program.
///
/// `#[projector(name = "sales", sync)]` runs the handler inside each append, in the append's
/// transaction. Without `sync`, the projector runs in the background. It goes with each of the
/// arguments below.
///
/// `#[projector(name = "sales", revision = 2, clear = clear_sales)]` replays the projector for each
/// tenant that has its tables from a lower revision. The revision is an integer from 1 to
/// 999,999,999, and 1 without the argument. `clear` is an `async fn(tenant: &str) -> laravel::Result<()>` that deletes
/// the tenant's rows of the projector's tables. A revision over 1 without `clear` doesn't compile.
///
/// `#[projector(name = "sales", erase = forget_sales)]` cleans the projector's tables when a person
/// is erased. `erase` is an `async fn(tenant: &str, person: &str) -> laravel::Result<()>` that
/// deletes the person's data from them.
#[proc_macro_attribute]
pub fn projector(attribute: TokenStream, item: TokenStream) -> TokenStream {
    expand(projector_of(attribute.into(), item.into()))
}

/// Makes an `async fn` the handler of a reactor, and adds the reactor to the program.
///
/// The reactor takes its stored name in `#[reactor(name = "order-mail")]`. The name is required,
/// and it has 1 to 128 characters. The attribute takes nothing else: a reactor has no `sync`,
/// no `revision` and no `clear`. The function has the shape of a projector's handler. It takes an event set of
/// the events that the reactor handles, then a `&redhaven_sourcery::Recorded`, and returns
/// `laravel::Result<()>`.
#[proc_macro_attribute]
pub fn reactor(attribute: TokenStream, item: TokenStream) -> TokenStream {
    expand(reactor_of(attribute.into(), item.into()))
}

fn expand(expanded: syn::Result<Tokens>) -> TokenStream {
    expanded
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

fn event_of(input: Tokens) -> syn::Result<Tokens> {
    let event: DeriveInput = syn::parse2(input)?;
    let ident = &event.ident;
    if !matches!(event.data, Data::Struct(_)) {
        let message = format!(
            "`{ident}` isn't a struct, and an event is a struct. Derive `Event` on the struct of \
             each event, and `EventSet` on the enum of the events of an aggregate"
        );
        return Err(syn::Error::new(ident.span(), message));
    }
    if !event.generics.params.is_empty() {
        let message = format!(
            "`{ident}` has generic parameters, and an event has none: one stored name names one \
             type. Make a struct for each concrete event"
        );
        return Err(syn::Error::new(event.generics.span(), message));
    }
    let (name, from, redact) = name_of(&event)?;
    let shape = from.as_ref().map(|old| shape_after(ident, old));
    let check = from.as_ref().map(|old| same_event(ident, old));
    let redaction = redact.as_ref().map(|redact| redaction_of(ident, redact));

    Ok(quote! {
        impl ::redhaven_sourcery::Event for #ident {
            const NAME: &'static str = #name;
            #shape
        }

        #check

        #redaction
    })
}

fn redaction_of(event: &Ident, redact: &Path) -> Tokens {
    let private = quote!(::redhaven_sourcery::__private);
    let redaction = quote_spanned!(redact.span()=> #private::Redaction::of::<#event>(#redact));
    quote! {
        const _: () = {
            #private::inventory::submit! { #redaction }
        };
    }
}

fn shape_after(event: &Ident, old: &Path) -> Tokens {
    let json = quote!(::redhaven_sourcery::__private::serde_json);
    let converted = quote_spanned! {old.span()=>
        <#old as ::redhaven_sourcery::Event>::from_shape(shape, payload).map(|read| {
            read.map(<#event as ::redhaven_sourcery::__private::Converts<#old>>::converted)
        })
    };
    quote! {
        const SHAPE: i32 = <#old as ::redhaven_sourcery::Event>::SHAPE + 1;

        fn from_shape(
            shape: i32,
            payload: #json::Value,
        ) -> ::core::option::Option<::core::result::Result<Self, #json::Error>> {
            if shape == <Self as ::redhaven_sourcery::Event>::SHAPE {
                return ::core::option::Option::Some(#json::from_value(payload));
            }
            #converted
        }
    }
}

fn same_event(event: &Ident, old: &Path) -> Tokens {
    let old_event = shown(old);
    let message = format!(
        "`{event}` and its older shape `{old_event}` have different stored names, and the shapes \
         of one event have one. Give both the same name in `#[event(name = \"...\")]`"
    );
    quote_spanned! {old.span()=>
        const _: () = ::core::assert!(
            ::redhaven_sourcery::__private::same_name(
                <#old as ::redhaven_sourcery::Event>::NAME,
                <#event as ::redhaven_sourcery::Event>::NAME,
            ),
            "{}",
            #message,
        );
    }
}

type Named = (LitStr, Option<Path>, Option<Path>);

fn name_of(event: &DeriveInput) -> syn::Result<Named> {
    let ident = &event.ident;
    let mut found = None;
    let attributes = event.attrs.iter();
    for attribute in attributes.filter(|attribute| attribute.path().is_ident("event")) {
        let mut name = None;
        let mut from: Option<Path> = None;
        let mut redact: Option<Path> = None;
        let parsed = attribute.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") && name.is_none() {
                name = Some(meta.value()?.parse::<LitStr>()?);
                return Ok(());
            }
            if meta.path.is_ident("from") && from.is_none() {
                from = Some(meta.value()?.parse()?);
                return Ok(());
            }
            if meta.path.is_ident("redact") && redact.is_none() {
                redact = Some(meta.value()?.parse()?);
                return Ok(());
            }
            Err(meta.error(TAKES_NAME))
        });
        let name = name
            .filter(|_| parsed.is_ok())
            .ok_or_else(|| syn::Error::new(attribute.span(), TAKES_NAME))?;
        if found.replace((name, from, redact)).is_some() {
            let message = format!(
                "`{ident}` has two `#[event]` attributes, and an event has one stored name. Keep \
                 one"
            );
            return Err(syn::Error::new(attribute.span(), message));
        }
    }
    let (name, from, redact) = found.ok_or_else(|| {
        let message = format!(
            "`{ident}` has no stored name. Add `#[event(name = \"...\")]` above it, such as \
             `#[event(name = \"order.placed\")]`. Sourcery stores the event under that name, and \
             never under the name of the struct"
        );
        syn::Error::new(ident.span(), message)
    })?;
    if name.value().is_empty() {
        let message = format!(
            "the stored name of `{ident}` is empty. Name the event, as in \
             `#[event(name = \"order.placed\")]`"
        );
        return Err(syn::Error::new(name.span(), message));
    }
    let length = name.value().chars().count();
    if length > LONGEST_NAME {
        let message = format!(
            "the stored name of `{ident}` has {length} characters, and a stored name has \
             {LONGEST_NAME} at most, so that a database column holds it. Give the event a shorter \
             name, as in `#[event(name = \"order.placed\")]`"
        );
        return Err(syn::Error::new(name.span(), message));
    }
    if let Some(old) = from.as_ref().filter(|old| old.is_ident(ident)) {
        let message = format!(
            "`{ident}` names itself in `from`, and `from` names the struct of the older shape. \
             Keep the older struct under another name, and name that one in `from`"
        );
        return Err(syn::Error::new(old.span(), message));
    }

    Ok((name, from, redact))
}

fn event_set_of(input: Tokens) -> syn::Result<Tokens> {
    let set: DeriveInput = syn::parse2(input)?;
    let ident = &set.ident;
    let Data::Enum(data) = &set.data else {
        let message = format!(
            "`{ident}` isn't an enum. Derive `EventSet` on an enum with one variant for each \
             event of the aggregate, as in `enum OrderEvent {{ Placed(OrderPlaced) }}`"
        );
        return Err(syn::Error::new(ident.span(), message));
    };
    if !set.generics.params.is_empty() {
        let message = format!(
            "`{ident}` has generic parameters, and an event set has none. Name the event struct \
             in each variant"
        );
        return Err(syn::Error::new(set.generics.span(), message));
    }
    let events = data
        .variants
        .iter()
        .map(|variant| event_in(ident, variant))
        .collect::<syn::Result<Vec<_>>>()?;
    let names = events
        .iter()
        .map(|(_, event)| quote!(<#event as ::redhaven_sourcery::Event>::NAME));
    let arms = events.iter().map(|(variant, event)| {
        quote!(Self::#variant(_) => <#event as ::redhaven_sourcery::Event>::NAME,)
    });
    let shapes = events.iter().map(|(variant, event)| {
        quote!(Self::#variant(_) => <#event as ::redhaven_sourcery::Event>::SHAPE,)
    });
    let froms = events.iter().map(|(variant, event)| {
        quote! {
            impl ::core::convert::From<#event> for #ident {
                fn from(event: #event) -> Self {
                    Self::#variant(event)
                }
            }
        }
    });
    let json = quote!(::redhaven_sourcery::__private::serde_json);
    let payloads = events
        .iter()
        .map(|(variant, _)| quote!(Self::#variant(ref event) => #json::to_value(event),));
    let readers = events.iter().map(|(variant, event)| {
        quote! {
            if name == <#event as ::redhaven_sourcery::Event>::NAME {
                return <#event as ::redhaven_sourcery::Event>::from_shape(shape, payload)
                    .map(|read| read.map(Self::#variant));
            }
        }
    });
    let unknown = if events.is_empty() {
        quote!(::core::mem::drop((name, shape, payload));)
    } else {
        Tokens::new()
    };
    let checks = distinct(ident, &events);

    Ok(quote! {
        impl ::redhaven_sourcery::EventSet for #ident {
            const NAMES: &'static [&'static str] = &[#(#names),*];

            fn name(&self) -> &'static str {
                match *self {
                    #(#arms)*
                }
            }

            fn shape(&self) -> i32 {
                match *self {
                    #(#shapes)*
                }
            }

            fn payload(&self) -> ::core::result::Result<#json::Value, #json::Error> {
                match *self {
                    #(#payloads)*
                }
            }

            fn from_stored(
                name: &str,
                shape: i32,
                payload: #json::Value,
            ) -> ::core::option::Option<::core::result::Result<Self, #json::Error>> {
                #(#readers)*
                #unknown
                ::core::option::Option::None
            }
        }

        #(#froms)*

        #checks
    })
}

fn event_in<'a>(set: &Ident, variant: &'a Variant) -> syn::Result<(&'a Ident, &'a Type)> {
    let only = match &variant.fields {
        Fields::Unnamed(fields) if fields.unnamed.len() == 1 => fields.unnamed.first(),
        _ => None,
    };
    let ident = &variant.ident;
    only.map(|field| (ident, &field.ty)).ok_or_else(|| {
        let message = format!(
            "the variant `{set}::{ident}` doesn't hold one event. Each variant of an event set \
             holds one event struct, as in `Placed(OrderPlaced)`"
        );
        syn::Error::new(variant.span(), message)
    })
}

fn distinct(set: &Ident, events: &[(&Ident, &Type)]) -> Tokens {
    let pairs = events
        .iter()
        .enumerate()
        .flat_map(|(at, second)| events.iter().take(at).map(move |first| (first, second)));
    pairs
        .map(|((_, first), (variant, second))| {
            let message = format!(
                "`{}` and `{}` have the same stored name, and each event of `{set}` needs a name \
                 of its own. Give each its own `#[event(name = \"...\")]`",
                shown(first),
                shown(second),
            );
            quote_spanned! {variant.span()=>
                const _: () = ::core::assert!(
                    !::redhaven_sourcery::__private::same_name(
                        <#first as ::redhaven_sourcery::Event>::NAME,
                        <#second as ::redhaven_sourcery::Event>::NAME,
                    ),
                    "{}",
                    #message,
                );
            }
        })
        .collect()
}

fn shown(ty: &impl ToTokens) -> String {
    quote!(#ty).to_string().replace(' ', "")
}

const SHAPE: &str = "async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()>";

fn projector_of(attribute: Tokens, item: Tokens) -> syn::Result<Tokens> {
    let handler = handler_of("projector", item)?;
    let Attribute { name, also } = projector_attribute(attribute, &handler.sig.ident)?;
    submitted("projector", &handler, &name, |_| Some(also))
}

fn reactor_of(attribute: Tokens, item: Tokens) -> syn::Result<Tokens> {
    let handler = handler_of("reactor", item)?;
    let name = reactor_attribute(attribute, &handler.sig.ident)?;
    submitted("reactor", &handler, &name, |set| {
        Some(quote!(.reacts(<#set as ::redhaven_sourcery::EventSet>::NAMES)))
    })
}

fn handler_of(kind: &str, item: Tokens) -> syn::Result<ItemFn> {
    syn::parse2(item).map_err(|error| {
        let message =
            format!("a {kind} is an `async fn`, as in `{SHAPE}`. Put `#[{kind}]` on its handler");
        syn::Error::new(error.span(), message)
    })
}

fn submitted(
    kind: &str,
    handler: &ItemFn,
    name: &LitStr,
    as_what: impl FnOnce(&Type) -> Option<Tokens>,
) -> syn::Result<Tokens> {
    let ident = &handler.sig.ident;
    if handler.sig.asyncness.is_none() {
        let message = format!("the {kind} `{ident}` isn't async. Write it as `{SHAPE}`");
        return Err(syn::Error::new(handler.sig.fn_token.span(), message));
    }
    let generics = &handler.sig.generics;
    if generics.type_params().next().is_some() || generics.const_params().next().is_some() {
        let message = format!(
            "the {kind} `{ident}` has generic parameters, and a {kind} has none. Name its \
             event set, as in `{SHAPE}`"
        );
        return Err(syn::Error::new(generics.span(), message));
    }
    if let Some(FnArg::Receiver(receiver)) = handler.sig.inputs.first() {
        let message = format!(
            "the {kind} `{ident}` takes `self`, and a {kind} is an `async fn` outside each \
             `impl`. Write it as `{SHAPE}`"
        );
        return Err(syn::Error::new(receiver.span(), message));
    }
    let (Some(FnArg::Typed(event)), 2) = (handler.sig.inputs.first(), handler.sig.inputs.len())
    else {
        let message = format!(
            "the {kind} `{ident}` takes the event set of the events that it handles, then \
             where each was recorded, as in `{SHAPE}`"
        );
        return Err(syn::Error::new(handler.sig.inputs.span(), message));
    };
    let set = &event.ty;
    let as_what = as_what(set);
    let json = quote!(::redhaven_sourcery::__private::serde_json);
    let private = quote!(::redhaven_sourcery::__private);
    let call = quote_spanned! {handler.sig.span()=>
        move |event| #ident(event, #private::recorded(recorded))
    };
    let start = match &handler.sig.output {
        ReturnType::Default => quote_spanned!(handler.sig.span()=> #private::handled),
        ReturnType::Type(_, returned) => quote_spanned!(returned.span()=> #private::handled),
    };

    Ok(quote! {
        #handler

        const _: () = {
            fn __redhaven_sourcery_handle<'a>(
                name: &str,
                shape: i32,
                payload: #json::Value,
                recorded: &'a ::redhaven_sourcery::Recorded,
            ) -> #private::Handled<'a> {
                #start::<#set, _, _, _>(name, shape, payload, #call,)
            }

            #private::inventory::submit! {
                #private::Projector::new(
                    #name,
                    __redhaven_sourcery_handle,
                    ::core::concat!(::core::file!(), ":", ::core::line!()),
                )
                #as_what
            }
        };
    })
}

struct Attribute {
    name: LitStr,
    also: Tokens,
}

fn projector_attribute(attribute: Tokens, ident: &Ident) -> syn::Result<Attribute> {
    let takes = format!(
        "`#[projector]` takes the stored name of the projector, as in `#[projector(name = \
         \"sales\")]`. Sourcery stores the checkpoint of `{ident}` under that name. After the \
         name, it takes `sync`, `revision`, `clear` and `erase`, as in `#[projector(name = \
         \"sales\", sync, revision = 2, clear = clear_sales, erase = forget_sales)]`"
    );
    let span = attribute.span();
    let parsed = (|input: ParseStream| {
        let (mut name, mut revision, mut clear, mut erase) = (None, None, None, None);
        let mut sync = false;
        for argument in Punctuated::<Argument, Token![,]>::parse_terminated(input)? {
            let twice = match argument {
                Argument::Sync => std::mem::replace(&mut sync, true),
                Argument::Name(value) => name.replace(value).is_some(),
                Argument::Revision(value) => revision.replace(value).is_some(),
                Argument::Clear(value) => clear.replace(value).is_some(),
                Argument::Erase(value) => erase.replace(value).is_some(),
            };
            if twice {
                return Err(input.error("an argument is there twice"));
            }
        }
        Ok((name, sync, revision, clear, erase))
    })
    .parse2(attribute);
    let Ok((Some(name), sync, revision, clear, erase)) = parsed else {
        return Err(syn::Error::new(span, takes));
    };
    let name = checked_name("projector", name, ident)?;
    let number = match &revision {
        Some(revision) => revision
            .base10_parse::<i32>()
            .ok()
            .filter(|number| (1..=HIGHEST_REVISION).contains(number))
            .ok_or_else(|| {
                let message = format!(
                    "the revision of the projector `{ident}` is an integer from 1 to \
                     {HIGHEST_REVISION}. Raise it by 1 to replay the projector, as in \
                     `revision = 2`"
                );
                syn::Error::new(revision.span(), message)
            })?,
        None => 1,
    };
    if let (Some(revision), None, true) = (&revision, &clear, number > 1) {
        let message = format!(
            "the projector `{ident}` has the revision {number} and no `clear`, so Sourcery can't \
             replay it. Write an `async fn clear_{ident}(tenant: &str) -> laravel::Result<()>` that \
             deletes the tenant's rows of the projector's tables, and name it, as in \
             `#[projector(name = \"{}\", revision = {number}, clear = clear_{ident})]`",
            name.value()
        );
        return Err(syn::Error::new(revision.span(), message));
    }
    let replays = clear.map(|clear| {
        let start = quote_spanned!(clear.span()=> ::std::boxed::Box::pin(#clear(tenant)));
        quote! {
            .replays(#number, {
                fn __redhaven_sourcery_clear(
                    tenant: &str,
                ) -> ::redhaven_sourcery::__private::Handling<'_> {
                    #start
                }
                __redhaven_sourcery_clear
            })
        }
    });

    let erases = erase.map(|erase| {
        let start = quote_spanned!(erase.span()=> ::std::boxed::Box::pin(#erase(tenant, person)));
        quote! {
            .erases({
                fn __redhaven_sourcery_erase<'a>(
                    tenant: &'a str,
                    person: &'a str,
                ) -> ::redhaven_sourcery::__private::Handling<'a> {
                    #start
                }
                __redhaven_sourcery_erase
            })
        }
    });
    let synchronous = sync.then(|| quote!(.synchronous()));
    let also = quote!(#synchronous #replays #erases);

    Ok(Attribute { name, also })
}

fn reactor_attribute(attribute: Tokens, ident: &Ident) -> syn::Result<LitStr> {
    let span = attribute.span();
    let parsed = (|input: ParseStream| {
        if input.parse::<Ident>()? != "name" {
            return Err(input.error("no such argument"));
        }
        input.parse::<Token![=]>()?;
        let name = input.parse::<LitStr>()?;
        input.parse::<Option<Token![,]>>()?;
        Ok(name)
    })
    .parse2(attribute);
    let name = parsed.map_err(|_| {
        let message = format!(
            "`#[reactor]` takes the stored name of the reactor and nothing else, as in \
             `#[reactor(name = \"order-mail\")]`. Sourcery stores the checkpoint of `{ident}` under \
             that name. A reactor has no `sync`: it runs in a job after the append commits, and only \
             a projector runs inside the append. A reactor has no `revision` and no `clear`: it \
             never handles an old event again, because its effect would repeat"
        );
        syn::Error::new(span, message)
    })?;
    checked_name("reactor", name, ident)
}

enum Argument {
    Sync,
    Name(LitStr),
    Revision(LitInt),
    Clear(Path),
    Erase(Path),
}

impl Parse for Argument {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let key: Ident = input.parse()?;
        if key == "sync" {
            return Ok(Self::Sync);
        }
        input.parse::<Token![=]>()?;
        match key.to_string().as_str() {
            "name" => input.parse().map(Self::Name),
            "revision" => input.parse().map(Self::Revision),
            "clear" => input.parse().map(Self::Clear),
            "erase" => input.parse().map(Self::Erase),
            _ => Err(syn::Error::new(key.span(), "no such argument")),
        }
    }
}

fn checked_name(kind: &str, name: LitStr, ident: &Ident) -> syn::Result<LitStr> {
    let length = name.value().chars().count();
    if length == 0 {
        let message = format!(
            "the stored name of the {kind} `{ident}` is empty. Name it, as in \
             `#[{kind}(name = \"sales\")]`"
        );
        return Err(syn::Error::new(name.span(), message));
    }
    if length > LONGEST_NAME {
        let message = format!(
            "the stored name of the {kind} `{ident}` has {length} characters, and a stored name \
             has {LONGEST_NAME} at most, so that a database column holds it. Give the {kind} a \
             shorter name, as in `#[{kind}(name = \"sales\")]`"
        );
        return Err(syn::Error::new(name.span(), message));
    }

    Ok(name)
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::{event_of, event_set_of, projector_of, reactor_of};

    fn error(expanded: syn::Result<proc_macro2::TokenStream>) -> String {
        expanded.unwrap_err().to_string()
    }

    fn text(expanded: syn::Result<proc_macro2::TokenStream>) -> String {
        expanded.unwrap().to_string()
    }

    #[test]
    fn an_event_has_its_stored_name() {
        let event = text(event_of(quote!(
            #[derive(Event)]
            #[event(name = "order.placed")]
            struct OrderPlaced {
                total: u64,
            }
        )));

        assert_eq!(
            event,
            quote!(
                impl ::redhaven_sourcery::Event for OrderPlaced {
                    const NAME: &'static str = "order.placed";
                }
            )
            .to_string(),
        );
    }

    #[test]
    fn an_event_has_no_generic_parameters() {
        for generic in [quote!(<T>), quote!(<'a>), quote!(<const N: usize>)] {
            let expanded = error(event_of(quote!(
                #[event(name = "order.noted")]
                struct OrderNoted #generic {
                    note: u64,
                }
            )));
            assert_eq!(
                expanded,
                "`OrderNoted` has generic parameters, and an event has none: one stored name names \
                 one type. Make a struct for each concrete event",
                "for {generic}",
            );
        }
        let bounded = text(event_of(quote!(
            #[event(name = "order.noted")]
            struct OrderNoted
            where
                u64: Clone,
            {
                note: u64,
            }
        )));
        assert_eq!(
            bounded,
            quote!(
                impl ::redhaven_sourcery::Event for OrderNoted {
                    const NAME: &'static str = "order.noted";
                }
            )
            .to_string(),
        );
    }

    #[test]
    fn an_event_without_a_stored_name_names_the_fix() {
        let missing = error(event_of(quote!(
            #[serde(rename = "x")]
            struct OrderPlaced;
        )));
        let empty = error(event_of(quote!(
            #[event(name = "")]
            struct OrderPlaced;
        )));

        assert_eq!(
            missing,
            "`OrderPlaced` has no stored name. Add `#[event(name = \"...\")]` above it, such as \
             `#[event(name = \"order.placed\")]`. Sourcery stores the event under that name, and \
             never under the name of the struct",
        );
        assert_eq!(
            empty,
            "the stored name of `OrderPlaced` is empty. Name the event, as in \
             `#[event(name = \"order.placed\")]`",
        );
    }

    #[test]
    fn an_event_takes_one_stored_name() {
        for wrong in [
            quote!(#[event(title = "order.placed")]),
            quote!(#[event(name)]),
            quote!(#[event(name = order)]),
            quote!(#[event(name = "order.placed", other = "x")]),
            quote!(#[event(name = "order.placed", name = "order.made")]),
            quote!(#[event(name = "order.placed", from = A, from = B)]),
            quote!(#[event(name = "order.placed", from = "A")]),
            quote!(#[event(name = "order.placed", from)]),
            quote!(#[event(name = "order.placed", redact = a, redact = b)]),
            quote!(#[event(name = "order.placed", redact = "a")]),
            quote!(#[event(redact = redact_placed)]),
            quote!(#[event(from = OrderPlacedV1)]),
            quote!(#[event()]),
            quote!(#[event]),
        ] {
            let expanded = error(event_of(quote!(
                #wrong
                struct OrderPlaced;
            )));
            assert_eq!(
                expanded,
                "`#[event]` takes the stored name of the event, as in \
                 `#[event(name = \"order.placed\")]`, and the struct of its older shape when the \
                 event has one, as in `#[event(name = \"order.placed\", from = OrderPlacedV1)]`. \
                 It also takes the function that blanks the values of a person in its stored \
                 events, as in `#[event(name = \"order.placed\", redact = redact_placed)]`",
                "for {wrong}",
            );
        }
        let two = error(event_of(quote!(
            #[event(name = "order.placed")]
            #[event(name = "order.made")]
            struct OrderPlaced;
        )));
        assert_eq!(
            two,
            "`OrderPlaced` has two `#[event]` attributes, and an event has one stored name. Keep \
             one",
        );
    }

    #[test]
    fn an_event_with_an_older_shape_reads_it_and_converts_it() {
        let expected = quote! {
            impl ::redhaven_sourcery::Event for OrderPlaced {
                const NAME: &'static str = "order.placed";
                const SHAPE: i32 = <old::OrderPlaced as ::redhaven_sourcery::Event>::SHAPE + 1;

                fn from_shape(
                    shape: i32,
                    payload: ::redhaven_sourcery::__private::serde_json::Value,
                ) -> ::core::option::Option<::core::result::Result<
                    Self,
                    ::redhaven_sourcery::__private::serde_json::Error
                >> {
                    if shape == <Self as ::redhaven_sourcery::Event>::SHAPE {
                        return ::core::option::Option::Some(
                            ::redhaven_sourcery::__private::serde_json::from_value(payload)
                        );
                    }
                    <old::OrderPlaced as ::redhaven_sourcery::Event>::from_shape(shape, payload)
                        .map(|read| {
                            read.map(
                                <OrderPlaced as ::redhaven_sourcery::__private::Converts<old::OrderPlaced>>::converted
                            )
                        })
                }
            }

            const _: () = ::core::assert!(
                ::redhaven_sourcery::__private::same_name(
                    <old::OrderPlaced as ::redhaven_sourcery::Event>::NAME,
                    <OrderPlaced as ::redhaven_sourcery::Event>::NAME,
                ),
                "{}",
                "`OrderPlaced` and its older shape `old::OrderPlaced` have different stored names, and the shapes of one event have one. Give both the same name in `#[event(name = \"...\")]`",
            );
        };
        for attribute in [
            quote!(#[event(name = "order.placed", from = old::OrderPlaced)]),
            quote!(#[event(from = old::OrderPlaced, name = "order.placed",)]),
        ] {
            let event = text(event_of(quote!(
                #attribute
                struct OrderPlaced;
            )));
            assert_eq!(event, expected.to_string());
        }
    }

    #[test]
    fn an_event_submits_its_redact_for_its_own_shape() {
        let expected = quote! {
            const _: () = {
                ::redhaven_sourcery::__private::inventory::submit! {
                    ::redhaven_sourcery::__private::Redaction::of::<OrderPlaced>(old::redact)
                }
            };
        }
        .to_string();
        let expanded = |attribute| {
            text(event_of(quote!(
                #attribute
                struct OrderPlaced;
            )))
        };
        for (with, without) in [
            (
                quote!(#[event(name = "order.placed", redact = old::redact)]),
                quote!(#[event(name = "order.placed")]),
            ),
            (
                quote!(#[event(redact = old::redact, from = V1, name = "order.placed")]),
                quote!(#[event(name = "order.placed", from = V1)]),
            ),
        ] {
            let without = expanded(without);
            assert!(!without.contains("submit"));
            assert_eq!(expanded(with), format!("{without} {expected}"));
        }
    }

    #[test]
    fn an_event_is_not_its_own_older_shape() {
        let itself = error(event_of(quote!(
            #[event(name = "order.placed", from = OrderPlaced)]
            struct OrderPlaced;
        )));
        assert_eq!(
            itself,
            "`OrderPlaced` names itself in `from`, and `from` names the struct of the older \
             shape. Keep the older struct under another name, and name that one in `from`",
        );
    }

    #[test]
    fn an_event_is_a_struct() {
        for not_a_struct in [
            quote!(
                #[event(name = "order")]
                enum OrderEvent {
                    Placed(OrderPlaced),
                }
            ),
            quote!(
                #[event(name = "order")]
                union OrderEvent {
                    placed: u64,
                }
            ),
        ] {
            assert_eq!(
                error(event_of(not_a_struct)),
                "`OrderEvent` isn't a struct, and an event is a struct. Derive `Event` on the \
                 struct of each event, and `EventSet` on the enum of the events of an aggregate",
            );
        }
        assert!(
            event_of(quote!(
                fn order() {}
            ))
            .is_err()
        );
    }

    #[test]
    fn an_event_set_names_its_events_and_converts_from_each() {
        let set = text(event_set_of(quote!(
            enum OrderEvent {
                Placed(OrderPlaced),
                Shipped(events::OrderShipped),
            }
        )));

        let expected = quote! {
            impl ::redhaven_sourcery::EventSet for OrderEvent {
                const NAMES: &'static [&'static str] = &[
                    <OrderPlaced as ::redhaven_sourcery::Event>::NAME,
                    <events::OrderShipped as ::redhaven_sourcery::Event>::NAME
                ];

                fn name(&self) -> &'static str {
                    match *self {
                        Self::Placed(_) => <OrderPlaced as ::redhaven_sourcery::Event>::NAME,
                        Self::Shipped(_) => <events::OrderShipped as ::redhaven_sourcery::Event>::NAME,
                    }
                }

                fn shape(&self) -> i32 {
                    match *self {
                        Self::Placed(_) => <OrderPlaced as ::redhaven_sourcery::Event>::SHAPE,
                        Self::Shipped(_) => <events::OrderShipped as ::redhaven_sourcery::Event>::SHAPE,
                    }
                }

                fn payload(&self) -> ::core::result::Result<
                    ::redhaven_sourcery::__private::serde_json::Value,
                    ::redhaven_sourcery::__private::serde_json::Error
                > {
                    match *self {
                        Self::Placed(ref event) => ::redhaven_sourcery::__private::serde_json::to_value(event),
                        Self::Shipped(ref event) => ::redhaven_sourcery::__private::serde_json::to_value(event),
                    }
                }

                fn from_stored(
                    name: &str,
                    shape: i32,
                    payload: ::redhaven_sourcery::__private::serde_json::Value,
                ) -> ::core::option::Option<::core::result::Result<
                    Self,
                    ::redhaven_sourcery::__private::serde_json::Error
                >> {
                    if name == <OrderPlaced as ::redhaven_sourcery::Event>::NAME {
                        return <OrderPlaced as ::redhaven_sourcery::Event>::from_shape(shape, payload)
                            .map(|read| read.map(Self::Placed));
                    }
                    if name == <events::OrderShipped as ::redhaven_sourcery::Event>::NAME {
                        return <events::OrderShipped as ::redhaven_sourcery::Event>::from_shape(shape, payload)
                            .map(|read| read.map(Self::Shipped));
                    }
                    ::core::option::Option::None
                }
            }

            impl ::core::convert::From<OrderPlaced> for OrderEvent {
                fn from(event: OrderPlaced) -> Self {
                    Self::Placed(event)
                }
            }

            impl ::core::convert::From<events::OrderShipped> for OrderEvent {
                fn from(event: events::OrderShipped) -> Self {
                    Self::Shipped(event)
                }
            }

            const _: () = ::core::assert!(
                !::redhaven_sourcery::__private::same_name(
                    <OrderPlaced as ::redhaven_sourcery::Event>::NAME,
                    <events::OrderShipped as ::redhaven_sourcery::Event>::NAME,
                ),
                "{}",
                "`OrderPlaced` and `events::OrderShipped` have the same stored name, and each event of `OrderEvent` needs a name of its own. Give each its own `#[event(name = \"...\")]`",
            );
        };
        assert_eq!(set, expected.to_string());
    }

    #[test]
    fn an_event_set_checks_each_pair_of_its_events() {
        let set = text(event_set_of(quote!(
            enum OrderEvent {
                Placed(OrderPlaced),
                Shipped(OrderShipped),
                Cancelled(OrderCancelled),
            }
        )));

        let pairs: Vec<_> = set
            .match_indices("have the same stored name")
            .map(|(at, _)| set[..at].rsplit('"').next().unwrap().to_owned())
            .collect();
        assert_eq!(
            pairs,
            [
                "`OrderPlaced` and `OrderShipped` ",
                "`OrderPlaced` and `OrderCancelled` ",
                "`OrderShipped` and `OrderCancelled` ",
            ],
        );
        let empty = text(event_set_of(quote!(
            enum OrderEvent {}
        )));
        assert!(!empty.contains("assert"));
        assert!(empty.contains("match * self { }"));
        assert!(!set.contains("drop"));
    }

    #[test]
    fn an_empty_event_set_reads_no_event() {
        let empty = text(event_set_of(quote!(
            enum NoEvent {}
        )));

        let reader = quote! {
            fn from_stored(
                name: &str,
                shape: i32,
                payload: ::redhaven_sourcery::__private::serde_json::Value,
            ) -> ::core::option::Option<::core::result::Result<
                Self,
                ::redhaven_sourcery::__private::serde_json::Error
            >> {
                ::core::mem::drop((name, shape, payload));
                ::core::option::Option::None
            }
        };
        assert!(empty.contains(&reader.to_string()), "{empty}");
    }

    #[test]
    fn a_stored_name_has_128_characters_at_most() {
        let longest = "é".repeat(128);
        let event = text(event_of(quote!(
            #[event(name = #longest)]
            struct OrderPlaced;
        )));
        assert!(event.contains(&longest));

        let longer = "é".repeat(129);
        let error = error(event_of(quote!(
            #[event(name = #longer)]
            struct OrderPlaced;
        )));
        assert_eq!(
            error,
            "the stored name of `OrderPlaced` has 129 characters, and a stored name has 128 at \
             most, so that a database column holds it. Give the event a shorter name, as in \
             `#[event(name = \"order.placed\")]`",
        );
    }

    #[test]
    fn each_variant_of_an_event_set_holds_one_event() {
        for (variant, wrong) in [
            ("Refunded", quote!(Refunded)),
            ("Placed", quote!(Placed(OrderPlaced, OrderShipped))),
            ("Noted", quote!(Noted())),
            (
                "Cancelled",
                quote!(Cancelled {
                    event: OrderCancelled
                }),
            ),
        ] {
            let expanded = error(event_set_of(quote!(
                enum OrderEvent {
                    Shipped(OrderShipped),
                    #wrong,
                }
            )));
            assert_eq!(
                expanded,
                format!(
                    "the variant `OrderEvent::{variant}` doesn't hold one event. Each variant of \
                     an event set holds one event struct, as in `Placed(OrderPlaced)`"
                ),
            );
        }
    }

    #[test]
    fn an_event_set_is_an_enum_without_generics() {
        let not_an_enum = error(event_set_of(quote!(
            struct OrderEvent(OrderPlaced);
        )));
        let generic = error(event_set_of(quote!(
            enum OrderEvent<T> {
                Placed(T),
            }
        )));

        assert_eq!(
            not_an_enum,
            "`OrderEvent` isn't an enum. Derive `EventSet` on an enum with one variant for each \
             event of the aggregate, as in `enum OrderEvent { Placed(OrderPlaced) }`",
        );
        assert_eq!(
            generic,
            "`OrderEvent` has generic parameters, and an event set has none. Name the event \
             struct in each variant",
        );
        assert!(
            event_set_of(quote!(
                fn order() {}
            ))
            .is_err()
        );
    }

    #[test]
    fn a_projector_submits_its_stored_name_and_a_handler_that_reads_its_event_set() {
        let expanded = text(projector_of(
            quote!(name = "sales"),
            quote!(
                async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {
                    Ok(())
                }
            ),
        ));

        let expected = quote! {
            async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {
                Ok(())
            }

            const _: () = {
                fn __redhaven_sourcery_handle<'a>(
                    name: &str,
                    shape: i32,
                    payload: ::redhaven_sourcery::__private::serde_json::Value,
                    recorded: &'a ::redhaven_sourcery::Recorded,
                ) -> ::redhaven_sourcery::__private::Handled<'a> {
                    ::redhaven_sourcery::__private::handled::<Sales, _, _, _>(
                        name,
                        shape,
                        payload,
                        move |event| sales(event, ::redhaven_sourcery::__private::recorded(recorded)),
                    )
                }

                ::redhaven_sourcery::__private::inventory::submit! {
                    ::redhaven_sourcery::__private::Projector::new(
                        "sales",
                        __redhaven_sourcery_handle,
                        ::core::concat!(::core::file!(), ":", ::core::line!()),
                    )
                }
            };
        };
        assert_eq!(expanded, expected.to_string());
    }

    #[test]
    fn a_projector_takes_one_stored_name_of_128_characters_at_most() {
        let handler = quote!(
            async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {
                Ok(())
            }
        );
        let takes = "`#[projector]` takes the stored name of the projector, as in \
                     `#[projector(name = \"sales\")]`. Sourcery stores the checkpoint of `sales` \
                     under that name. After the name, it takes `sync`, `revision`, `clear` and \
                     `erase`, as in `#[projector(name = \"sales\", sync, revision = 2, clear = \
                     clear_sales, erase = forget_sales)]`";
        for wrong in [
            quote!(),
            quote!("sales"),
            quote!(title = "sales"),
            quote!(name = sales),
            quote!(name = "sales", other = "x"),
            quote!(name = "sales", name = "x"),
            quote!(name = "sales", revision = "2"),
            quote!(name = "sales", clear = 1),
            quote!(name = "sales", erase = 1),
            quote!(name = "sales", erase = a, erase = b),
            quote!(name = "sales", sync, sync),
            quote!(name = "sales", sync = true),
            quote!(name = "sales", clear),
            quote!(revision = 1),
        ] {
            let error = error(projector_of(wrong.clone(), handler.clone()));
            assert_eq!(error, takes, "{wrong}");
        }
        let empty = error(projector_of(quote!(name = ""), handler.clone()));
        assert_eq!(
            empty,
            "the stored name of the projector `sales` is empty. Name it, as in \
             `#[projector(name = \"sales\")]`"
        );
        let longest = "é".repeat(128);
        let named = text(projector_of(quote!(name = #longest), handler.clone()));
        assert!(named.contains(&longest));
        let longer = "é".repeat(129);
        let long = error(projector_of(quote!(name = #longer), handler));
        assert_eq!(
            long,
            "the stored name of the projector `sales` has 129 characters, and a stored name has \
             128 at most, so that a database column holds it. Give the projector a shorter name, \
             as in `#[projector(name = \"sales\")]`"
        );
    }

    #[test]
    fn a_projector_takes_a_revision_from_1_and_one_over_1_needs_a_clear() {
        let expanded = |attribute| {
            projector_of(
                attribute,
                quote!(
                    async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {}
                ),
            )
        };
        let plain = text(expanded(quote!(name = "sales")));
        assert_eq!(text(expanded(quote!(name = "sales", revision = 1,))), plain);
        for (attribute, revision) in [
            (quote!(name = "sales", clear = tables::clear), quote!(1i32)),
            (
                quote!(clear = tables::clear, revision = 2, name = "sales"),
                quote!(2i32),
            ),
            (
                quote!(name = "sales", revision = 999999999, clear = tables::clear),
                quote!(999999999i32),
            ),
        ] {
            let replays = quote! {
                .replays(#revision, {
                    fn __redhaven_sourcery_clear(
                        tenant: &str,
                    ) -> ::redhaven_sourcery::__private::Handling<'_> {
                        ::std::boxed::Box::pin(tables::clear(tenant))
                    }
                    __redhaven_sourcery_clear
                })
            };
            let found = text(expanded(attribute));
            assert!(found.contains(&replays.to_string()), "{found}");
        }

        for wrong in [quote!(0), quote!(1000000000), quote!(2147483648)] {
            assert_eq!(
                error(expanded(
                    quote!(name = "sales", revision = #wrong, clear = clear)
                )),
                "the revision of the projector `sales` is an integer from 1 to 999999999. Raise \
                 it by 1 to replay the projector, as in `revision = 2`"
            );
        }
        assert_eq!(
            error(expanded(quote!(name = "daily", revision = 2))),
            "the projector `sales` has the revision 2 and no `clear`, so Sourcery can't replay it. \
             Write an `async fn clear_sales(tenant: &str) -> laravel::Result<()>` that deletes the \
             tenant's rows of the projector's tables, and name it, as in `#[projector(name = \
             \"daily\", revision = 2, clear = clear_sales)]`"
        );
    }

    #[test]
    fn a_projector_takes_sync_with_each_other_argument_or_alone() {
        let expanded = |attribute| {
            text(projector_of(
                attribute,
                quote!(
                    async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {}
                ),
            ))
        };
        let synchronous = format!(" {}", quote!(.synchronous()));
        for (with, without) in [
            (quote!(name = "sales", sync), quote!(name = "sales")),
            (
                quote!(sync, name = "sales", revision = 2, clear = a, erase = b,),
                quote!(name = "sales", revision = 2, clear = a, erase = b),
            ),
        ] {
            let (with, without) = (expanded(with), expanded(without));
            assert!(with.contains(&synchronous) && !without.contains(&synchronous));
            assert_eq!(with.replace(&synchronous, ""), without);
        }
    }

    #[test]
    fn a_projector_takes_an_erase_with_a_clear_or_without_one() {
        let expanded = |attribute| {
            text(projector_of(
                attribute,
                quote!(
                    async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {}
                ),
            ))
        };
        let erases = quote! {
            .erases({
                fn __redhaven_sourcery_erase<'a>(
                    tenant: &'a str,
                    person: &'a str,
                ) -> ::redhaven_sourcery::__private::Handling<'a> {
                    ::std::boxed::Box::pin(tables::forget(tenant, person))
                }
                __redhaven_sourcery_erase
            })
        }
        .to_string();
        let plain = expanded(quote!(name = "sales"));
        let clears = expanded(quote!(name = "sales", clear = tables::clear));
        let alone = expanded(quote!(name = "sales", erase = tables::forget));
        let both = expanded(quote!(
            erase = tables::forget,
            name = "sales",
            clear = tables::clear
        ));
        assert!(!plain.contains("erases") && !clears.contains("erases"));
        assert_eq!(alone.replace(&format!(" {erases}"), ""), plain);
        assert_eq!(both.replace(&format!(" {erases}"), ""), clears);
        assert!(both.contains("replays") && alone != plain && both != clears);
    }

    #[test]
    fn a_projector_is_an_async_fn_of_its_event_set_and_where_each_was_recorded() {
        let shape = "async fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()>";
        let name = quote!(name = "sales");
        let not_async = error(projector_of(
            name.clone(),
            quote!(
                fn sales(event: Sales, recorded: &Recorded) -> laravel::Result<()> {}
            ),
        ));
        assert_eq!(
            not_async,
            format!("the projector `sales` isn't async. Write it as `{shape}`")
        );
        let generic = error(projector_of(
            name.clone(),
            quote!(
                async fn sales<E>(event: E, recorded: &Recorded) -> laravel::Result<()> {}
            ),
        ));
        assert_eq!(
            generic,
            format!(
                "the projector `sales` has generic parameters, and a projector has none. Name its \
                 event set, as in `{shape}`"
            )
        );
        let constant = error(projector_of(
            name.clone(),
            quote!(
                async fn sales<const N: usize>(
                    event: Sales,
                    recorded: &Recorded,
                ) -> laravel::Result<()> {
                }
            ),
        ));
        assert_eq!(constant, generic);
        assert!(
            projector_of(
                name.clone(),
                quote!(
                    async fn sales<'a>(
                        event: Sales,
                        recorded: &'a Recorded,
                    ) -> laravel::Result<()> {
                    }
                ),
            )
            .is_ok(),
            "a lifetime is no generic parameter of the event set"
        );
        for receiver in [quote!(&self), quote!(self), quote!(&mut self)] {
            let method = error(projector_of(
                name.clone(),
                quote!(
                    async fn sales(#receiver, event: Sales, recorded: &Recorded) -> laravel::Result<()> {}
                ),
            ));
            assert_eq!(
                method,
                format!(
                    "the projector `sales` takes `self`, and a projector is an `async fn` outside \
                     each `impl`. Write it as `{shape}`"
                ),
                "{receiver}"
            );
        }
        for inputs in [
            quote!(event: Sales),
            quote!(event: Sales, recorded: &Recorded, more: u8),
            quote!(),
        ] {
            let wrong = error(projector_of(
                name.clone(),
                quote!(
                    async fn sales(#inputs) -> laravel::Result<()> {}
                ),
            ));
            assert_eq!(
                wrong,
                format!(
                    "the projector `sales` takes the event set of the events that it handles, \
                     then where each was recorded, as in `{shape}`"
                ),
                "{inputs}"
            );
        }
        let not_a_fn = error(projector_of(
            name,
            quote!(
                struct Sales;
            ),
        ));
        assert_eq!(
            not_a_fn,
            format!(
                "a projector is an `async fn`, as in `{shape}`. Put `#[projector]` on its handler"
            )
        );
    }

    #[test]
    fn a_reactor_submits_a_projector_that_reacts_to_the_names_of_its_event_set() {
        let handler = quote!(
            async fn mail(event: Orders, recorded: &Recorded) -> laravel::Result<()> {
                Ok(())
            }
        );
        let reactor = text(reactor_of(quote!(name = "mail",), handler.clone()));
        let projector = text(projector_of(quote!(name = "mail"), handler));
        let reacts = quote!(.reacts(<Orders as ::redhaven_sourcery::EventSet>::NAMES)).to_string();
        assert!(!projector.contains(&reacts));
        assert_eq!(reactor.replace(&format!(" {reacts}"), ""), projector);
        assert_ne!(reactor, projector);
    }

    #[test]
    fn a_reactor_takes_its_stored_name_and_nothing_else() {
        let handler = quote!(
            async fn mail(event: Orders, recorded: &Recorded) -> laravel::Result<()> {}
        );
        for wrong in [
            quote!(),
            quote!("mail"),
            quote!(title = "mail"),
            quote!(name = mail),
            quote!(name = "mail", name = "x"),
            quote!(name = "mail", revision = 2),
            quote!(name = "mail", clear = clear),
            quote!(name = "mail", erase = forget),
            quote!(name = "mail", tries = 3),
            quote!(name = "mail", sync),
        ] {
            assert_eq!(
                error(reactor_of(wrong.clone(), handler.clone())),
                "`#[reactor]` takes the stored name of the reactor and nothing else, as in \
                 `#[reactor(name = \"order-mail\")]`. Sourcery stores the checkpoint of `mail` \
                 under that name. A reactor has no `sync`: it runs in a job after the append \
                 commits, and only a projector runs inside the append. A reactor has no `revision` \
                 and no `clear`: it never handles an old event again, because its effect would \
                 repeat",
                "{wrong}"
            );
        }
        assert_eq!(
            error(reactor_of(quote!(name = ""), handler.clone())),
            "the stored name of the reactor `mail` is empty. Name it, as in \
             `#[reactor(name = \"sales\")]`"
        );
        let not_async = quote!(
            fn mail(event: Orders, recorded: &Recorded) -> laravel::Result<()> {}
        );
        assert_eq!(
            error(reactor_of(quote!(name = "mail"), not_async)),
            "the reactor `mail` isn't async. Write it as `async fn sales(event: Sales, recorded: \
             &Recorded) -> laravel::Result<()>`"
        );
        assert_eq!(
            error(reactor_of(
                quote!(name = "mail"),
                quote!(
                    struct Mail;
                )
            )),
            "a reactor is an `async fn`, as in `async fn sales(event: Sales, recorded: &Recorded) \
             -> laravel::Result<()>`. Put `#[reactor]` on its handler"
        );
    }
}
