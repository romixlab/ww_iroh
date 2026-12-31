//! Endpoints on this host that call each other: who is let in, who is refused and what is bounded.
//!
//! No relay and no address lookup: every endpoint is on a loopback socket and is dialled at its address. The time of
//! the accepting side is a clock the test moves; QUIC's own time is real and decides no outcome but the one of the
//! test for a silent peer, which waits for it.

#![expect(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "a panic fails the test; the lints' own exemption covers test functions, not the kit"
)]

mod bounds;
mod gate;
mod kit;
mod link;
