//! WireWeaver APIs over [iroh](https://docs.rs/iroh): a program serves its API to another one that is named by its
//! public key, and calls the other's API the same way.
//!
//! iroh connects two endpoints by key, directly or through a relay, and encrypts between the two ends. This crate adds
//! what a server needs in front of that: a gate that decides who is let in, bounds on what a peer may take, and the
//! streams as `wire_weaver_server` and `wire_weaver_client` take them. The program makes the iroh endpoint itself, so
//! relays, address lookup and the secret key are its own choice.
//!
//! - [`Dialler`] connects to an endpoint, sends the first message when there is one, waits for the gate's yes and gives
//!   an opener for a WireWeaver client. It builds for `wasm32-unknown-unknown` with `default-features = false`.

pub mod close;
mod dial;
mod stream;

pub use close::CloseReason;
pub use dial::{Connected, DIAL_WAIT, DialError, Dialler};
pub use iroh;
pub use stream::Stream;
