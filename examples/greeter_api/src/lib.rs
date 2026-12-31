//! The API of the greeter example: a greeting, and the key a call came from.
#![cfg_attr(not(feature = "std"), no_std)]

use ww_api::prelude::*;

/// Greets whoever calls.
#[ww_api_root]
pub trait GreeterApi {
    /// Says hello to `name`.
    #[effect(read)]
    fn greet(name: &'i str) -> Greeting<'i>;
    /// The key the connection of this call proved; all zeros when the transport proves none.
    #[effect(read)]
    fn caller() -> [u8; 32];
}

/// What the greeter says.
#[derive_shrink_wrap(owned(feature = "std"), derive(Debug, Clone, PartialEq, Eq))]
pub struct Greeting<'i> {
    /// The greeting, with the caller's name in it.
    pub text: &'i str,
}

/// `Greeter`, the API as an async trait.
#[cfg(feature = "local")]
mod local {
    wire_weaver::ww_codegen!(crate::GreeterApi, local_trait = "Greeter",);
}
#[cfg(feature = "local")]
pub use local::Greeter;
