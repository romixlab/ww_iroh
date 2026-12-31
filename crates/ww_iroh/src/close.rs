//! The codes a connection of this crate is closed with, and what they say.

use core::fmt;

use iroh::endpoint::{ConnectionError, TransportErrorCode};

/// The gate did not let the peer in, for whatever reason.
pub const REFUSED: u32 = 1;
/// The server, or the peer's share of it, is full.
pub const BUSY: u32 = 2;
/// The program ended a peer that was let in.
pub const ENDED: u32 = 3;
/// The server stops.
pub const STOPPING: u32 = 4;
/// The connection had no stream open for too long.
pub const IDLE: u32 = 5;

/// Why the other side closed a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    /// [`REFUSED`]: the gate did not let this side in.
    Refused,
    /// [`BUSY`], or refused before the handshake: the server or this side's share of it is full.
    Busy,
    /// [`ENDED`]: this side was let in, and the program then ended it.
    Ended,
    /// [`STOPPING`]: the server stops.
    Stopping,
    /// [`IDLE`]: no stream was open for too long.
    Idle,
    /// A code this crate does not send.
    Other(u64),
}

impl CloseReason {
    /// What the other side said with `error`; `None` when it said nothing, as for a lost connection.
    pub(crate) fn of(error: &ConnectionError) -> Option<Self> {
        match error {
            ConnectionError::ApplicationClosed(close) => {
                let code = close.error_code.into_inner();
                Some(match u32::try_from(code) {
                    Ok(REFUSED) => Self::Refused,
                    Ok(BUSY) => Self::Busy,
                    Ok(ENDED) => Self::Ended,
                    Ok(STOPPING) => Self::Stopping,
                    Ok(IDLE) => Self::Idle,
                    _ => Self::Other(code),
                })
            }
            ConnectionError::ConnectionClosed(close) if close.error_code == TransportErrorCode::CONNECTION_REFUSED => {
                Some(Self::Busy)
            }
            _ => None,
        }
    }
}

impl fmt::Display for CloseReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused => f.write_str("the other side refused"),
            Self::Busy => f.write_str("the other side has no room for another connection"),
            Self::Ended => f.write_str("the other side ended this peer"),
            Self::Stopping => f.write_str("the other side stops"),
            Self::Idle => f.write_str("the connection had no stream open for too long"),
            Self::Other(code) => write!(f, "the other side closed the connection with code {code}"),
        }
    }
}
