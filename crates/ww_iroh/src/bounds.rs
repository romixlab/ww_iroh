//! What peers may take of the accepting side.

use core::fmt;
use core::time::Duration;

use exact_units::Bytes;
use iroh::endpoint::{IdleTimeout, QuicTransportConfig, VarInt, VarIntBoundsExceeded};

/// The default of each bound.
pub mod defaults {
    use core::time::Duration;

    use exact_units::Bytes;

    /// [`Bounds::connections_max`](super::Bounds::connections_max)
    pub const CONNECTIONS_MAX: u16 = 64;
    /// [`Bounds::connections_per_peer_max`](super::Bounds::connections_per_peer_max)
    pub const CONNECTIONS_PER_PEER_MAX: u16 = 4;
    /// [`Bounds::unproven_max`](super::Bounds::unproven_max)
    pub const UNPROVEN_MAX: u16 = 16;
    /// [`Bounds::unproven_per_peer_max`](super::Bounds::unproven_per_peer_max)
    pub const UNPROVEN_PER_PEER_MAX: u16 = 4;
    /// [`Bounds::unproven_wait`](super::Bounds::unproven_wait)
    pub const UNPROVEN_WAIT: Duration = Duration::from_secs(10);
    /// [`Bounds::first_message_max`](super::Bounds::first_message_max)
    pub const FIRST_MESSAGE_MAX: Bytes<u32> = Bytes::new(1024);
    /// [`Bounds::refusal_wait`](super::Bounds::refusal_wait)
    pub const REFUSAL_WAIT: Duration = Duration::from_millis(250);
    /// [`Bounds::streams_max`](super::Bounds::streams_max)
    pub const STREAMS_MAX: u16 = 16;
    /// [`Bounds::openings_per_peer_max`](super::Bounds::openings_per_peer_max)
    pub const OPENINGS_PER_PEER_MAX: u16 = 4;
    /// [`Bounds::message_max`](super::Bounds::message_max)
    pub const MESSAGE_MAX: Bytes<u32> = Bytes::new(64 * 1024);
    /// [`Bounds::idle_max`](super::Bounds::idle_max)
    pub const IDLE_MAX: Duration = Duration::from_secs(60);
}

/// What a connection that was let in may have in flight on all its streams together, not yet read by the server.
pub(crate) const CONNECTION_WINDOW: u32 = 8 * 1024 * 1024;

/// How often iroh keeps a quiet connection alive, the longest interval it takes.
const KEEP_ALIVE: Duration = Duration::from_secs(5);

/// The bounds of the accepting side. A limit of 0 lets nothing through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// Connections that were let in, at once. Unproven ones have places of their own. At the limit a new connection is
    /// refused before its handshake.
    pub connections_max: u16,
    /// Connections of one key that were let in, at once.
    pub connections_per_peer_max: u16,
    /// Connections that are in their handshake or that the gate has not let in yet, at once.
    pub unproven_max: u16,
    /// Unproven connections at once from one sender: one IPv4 address, one IPv6 /64 network or one key behind a relay,
    /// and, once the handshake proved it, one key.
    pub unproven_per_peer_max: u16,
    /// How long a connection may stay unproven, its handshake included.
    pub unproven_wait: Duration,
    /// The longest first message.
    pub first_message_max: Bytes<u32>,
    /// How long after a question to the gate a refusal is sent at the earliest, so that its time tells nothing.
    pub refusal_wait: Duration,
    /// Streams one connection may have open, at once. Each is one WireWeaver connection.
    pub streams_max: u16,
    /// Streams of one key that wait for the server's first answer, at once. The WireWeaver listener opens few streams
    /// at a time for everybody, and this keeps one peer from holding all of these places.
    pub openings_per_peer_max: u16,
    /// The longest message a client may send. A longer one is not read, and its stream ends. Fixed while the link runs.
    pub message_max: Bytes<u32>,
    /// How long a peer may send no packet, and how long a connection may have no stream open. iroh gives up a direct
    /// path that is silent for 15 s, so a longer value does not keep a peer that vanished.
    pub idle_max: Duration,
}

impl Default for Bounds {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl Bounds {
    /// Every bound at its default.
    pub const DEFAULT: Self = Self {
        connections_max: defaults::CONNECTIONS_MAX,
        connections_per_peer_max: defaults::CONNECTIONS_PER_PEER_MAX,
        unproven_max: defaults::UNPROVEN_MAX,
        unproven_per_peer_max: defaults::UNPROVEN_PER_PEER_MAX,
        unproven_wait: defaults::UNPROVEN_WAIT,
        first_message_max: defaults::FIRST_MESSAGE_MAX,
        refusal_wait: defaults::REFUSAL_WAIT,
        streams_max: defaults::STREAMS_MAX,
        openings_per_peer_max: defaults::OPENINGS_PER_PEER_MAX,
        message_max: defaults::MESSAGE_MAX,
        idle_max: defaults::IDLE_MAX,
    };

    /// The most streams all peers together can have open: `connections_max` times `streams_max`.
    ///
    /// Give it to the server as `wire_weaver_server::Limits::connections_max`. That limit is shared, and with a lower
    /// one a single peer could take every place of the server.
    #[must_use]
    pub fn streams_total_max(&self) -> usize {
        usize::from(self.connections_max) * usize::from(self.streams_max)
    }

    /// The QUIC settings of a connection that is not let in yet: no stream for the API, one for the first message and
    /// no more memory than that message needs.
    pub(crate) fn unproven_transport(&self) -> Result<QuicTransportConfig, BoundsError> {
        let idle = IdleTimeout::try_from(self.idle_max).map_err(BoundsError::IdleTooLong)?;
        // one byte more than allowed shows that a message is too long
        let window = VarInt::from_u32(self.first_message_max.get().saturating_add(1));
        let alive = KEEP_ALIVE.min(self.idle_max / 3);
        Ok(QuicTransportConfig::builder()
            .max_concurrent_bidi_streams(VarInt::from_u32(0))
            .max_concurrent_uni_streams(VarInt::from_u32(1))
            .receive_window(window)
            .datagram_receive_buffer_size(None)
            .max_idle_timeout(Some(idle))
            .keep_alive_interval(alive)
            .default_path_keep_alive_interval(alive)
            .build())
    }
}

/// Why bounds are not taken.
#[derive(Debug)]
pub enum BoundsError {
    /// `idle_max` is longer than QUIC carries.
    IdleTooLong(VarIntBoundsExceeded),
    /// `message_max` differs from the one the link was started with.
    MessageMaxFixed,
}

impl fmt::Display for BoundsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::IdleTooLong(_) => "idle_max is longer than QUIC carries",
            Self::MessageMaxFixed => "message_max is fixed while the link runs",
        })
    }
}

impl std::error::Error for BoundsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::IdleTooLong(e) => Some(e),
            Self::MessageMaxFixed => None,
        }
    }
}
