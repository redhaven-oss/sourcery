//! Internal to `redhaven-sourcery`, and not for direct use. An application adds `redhaven-sourcery`,
//! and it brings this crate with it.
//!
//! The derives of `redhaven-sourcery`: `Event` for an event, and `EventSet` for the events of an
//! aggregate.
//!
//! The crate reads and writes Rust syntax, and knows nothing of events or of the framework. So the
//! compiler keeps the rest of `redhaven-sourcery` out of it. The code that the derives write names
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
use quote::{quote, quote_spanned};
use syn::parse::ParseStream;
use syn::spanned::Spanned;
use syn::{Data, DeriveInput, Fields, Ident, LitStr, Token, Type, Variant};

const TAKES_NAME: &str = "`#[event]` takes the stored name of the event, as in \
                          `#[event(name = \"order.placed\")]`";

/// Implements `redhaven_sourcery::Event` for the struct of an event.
///
/// The struct takes its stored name in `#[event(name = "order.placed")]`. The name is required,
/// and it can't be empty. The stored name never comes from the name of the struct or from its
/// path. One stored name names one type, so an event has no generic parameters.
#[proc_macro_derive(Event, attributes(event))]
pub fn derive_event(input: TokenStream) -> TokenStream {
    expand(event_of(input.into()))
}

/// Implements `redhaven_sourcery::EventSet` for the enum of the events of an aggregate. For each
/// variant, it implements `From<E>` for the enum, where `E` is the event struct of the variant.
///
/// Each variant holds one event struct, as in `Placed(OrderPlaced)`. Two events of one set with
/// the same stored name don't compile.
#[proc_macro_derive(EventSet)]
pub fn derive_event_set(input: TokenStream) -> TokenStream {
    expand(event_set_of(input.into()))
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
    let name = name_of(&event)?;

    Ok(quote! {
        impl ::redhaven_sourcery::Event for #ident {
            const NAME: &'static str = #name;
        }
    })
}

fn name_of(event: &DeriveInput) -> syn::Result<LitStr> {
    let ident = &event.ident;
    let mut name = None;
    let attributes = event.attrs.iter();
    for attribute in attributes.filter(|attribute| attribute.path().is_ident("event")) {
        let found = attribute
            .parse_args_with(|input: ParseStream| {
                let key: Ident = input.parse()?;
                input.parse::<Token![=]>()?;
                Ok((key, input.parse::<LitStr>()?))
            })
            .ok()
            .filter(|(key, _)| key == "name")
            .ok_or_else(|| syn::Error::new(attribute.span(), TAKES_NAME))?;
        if name.replace(found.1).is_some() {
            let message = format!(
                "`{ident}` has two `#[event]` attributes, and an event has one stored name. Keep \
                 one"
            );
            return Err(syn::Error::new(attribute.span(), message));
        }
    }
    let name: LitStr = name.ok_or_else(|| {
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

    Ok(name)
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
    let froms = events.iter().map(|(variant, event)| {
        quote! {
            impl ::core::convert::From<#event> for #ident {
                fn from(event: #event) -> Self {
                    Self::#variant(event)
                }
            }
        }
    });
    let checks = distinct(ident, &events);

    Ok(quote! {
        impl ::redhaven_sourcery::EventSet for #ident {
            const NAMES: &'static [&'static str] = &[#(#names),*];

            fn name(&self) -> &'static str {
                match *self {
                    #(#arms)*
                }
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

fn shown(ty: &Type) -> String {
    quote!(#ty).to_string().replace(' ', "")
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::{event_of, event_set_of};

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
            quote!(#[event]),
        ] {
            let expanded = error(event_of(quote!(
                #wrong
                struct OrderPlaced;
            )));
            assert_eq!(
                expanded,
                "`#[event]` takes the stored name of the event, as in \
                 `#[event(name = \"order.placed\")]`",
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
}
