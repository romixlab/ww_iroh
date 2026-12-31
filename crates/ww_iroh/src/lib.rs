//! WireWeaver APIs over [iroh](https://docs.rs/iroh): a program serves its API to another one that is named by its
//! public key, and calls the other's API the same way.
//!
//! iroh connects two endpoints by key, directly or through a relay, and encrypts between the two ends. This crate adds
//! what a server needs in front of that: a gate that decides who is let in, bounds on what a peer may take, and the
//! streams as `wire_weaver_server` and `wire_weaver_client` take them. The program makes the iroh endpoint itself, so
//! relays, address lookup and the secret key are its own choice.
//!
//! - `Acceptor` (feature `accept`, on by default) takes connections of one protocol name (ALPN), asks the program's
//!   `Gate` and hands each stream to a WireWeaver listener with the peer's key as `Peer::Key`.
//! - [`Dialler`] connects to an endpoint, sends the first message when there is one, waits for the gate's yes and gives
//!   an opener for a WireWeaver client. It builds for `wasm32-unknown-unknown` with `default-features = false`.
//!
//! # How a connection is let in
//!
//! 1. The handshake proves the peer's key. Until the gate says yes the connection is unproven.
//! 2. The gate decides by the key: yes, no, or it asks for the first message. The dialler sends that message on a
//!    one-way stream of its own, so it can never be taken for the start of an API call.
//! 3. The gate decides by the message, a secret for example. `same_secret` compares two in constant time.
//! 4. After a yes, and never before, the peer gets credit to open streams. An unproven peer that opens one breaks the
//!    QUIC protocol, and its connection ends.
//!
//! A gate that fails or panics refuses, and so do a late, a malformed and a too long message. Catching a panic needs a
//! program built with `panic = "unwind"`; with `abort` the panic ends the program, which lets nobody in either.
//!
//! # What a refused peer learns
//!
//! Every refusal is the close code [`close::REFUSED`] with the same reason text, and is sent no sooner than
//! `Bounds::refusal_wait` after the question was put. A gate that answers within that time therefore takes the same
//! time for a wrong, an ended and an expired secret. What still shows is the step that refused (by key, or after the
//! message), a gate that is slower than that, and a full server ([`close::BUSY`]).
//!
//! # What a peer can take, and what a flood can still do
//!
//! `Bounds` holds every limit with its default. One peer cannot take what others need: its own limits (per peer) are
//! below the shared ones, for connections, for unproven connections and for streams that wait for their opening.
//!
//! Keys cost nothing to make, so many keys are a different matter. A flood from many keys and many addresses can keep
//! all places for unproven connections taken, each for up to `Bounds::unproven_wait`. New peers are then turned away
//! until places are free. Peers that were let in before keep their connections, their streams and their places, and
//! memory stays bounded: an unproven connection may send no more than its first message. The flood also costs the work
//! of its handshakes. Half of the places are kept from senders that did not show they receive at their address, so
//! forged addresses alone fill only the other half.

#[cfg(feature = "accept")]
mod accept;
#[cfg(feature = "accept")]
mod bounds;
#[cfg(feature = "accept")]
mod clock;
pub mod close;
mod dial;
#[cfg(feature = "accept")]
mod gate;
#[cfg(feature = "accept")]
mod places;
mod stream;

#[cfg(feature = "accept")]
pub use accept::{Acceptor, Guest, Link};
#[cfg(feature = "accept")]
pub use bounds::{Bounds, BoundsError, defaults};
#[cfg(feature = "accept")]
pub use clock::{Clock, LinkClock, Sleep, SystemClock};
pub use close::CloseReason;
pub use dial::{Connected, DIAL_WAIT, DialError, Dialler};
#[cfg(feature = "accept")]
pub use gate::{Answer, Gate, GateError, KeyAnswer, Refused, same_secret};
pub use iroh;
pub use stream::Stream;
