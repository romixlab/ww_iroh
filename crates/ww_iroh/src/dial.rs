//! The dialling side: a connection to an endpoint by its key, and its streams.

use core::fmt;
use core::future::Future;
use core::time::Duration;
use std::io;
use std::sync::{Arc, Mutex};

use iroh::endpoint::{ConnectOptions, Connection, QuicTransportConfig, RecvStream, SendStream, VarInt};
use iroh::{Endpoint, EndpointAddr};

use crate::close::CloseReason;
use crate::stream::{LinkStream, Stream};

/// How long a dial may take, the gate's answer included, unless the program sets another time.
pub const DIAL_WAIT: Duration = Duration::from_secs(15);

/// Dials endpoints that serve one protocol name (ALPN).
#[derive(Clone)]
pub struct Dialler {
    endpoint: Endpoint,
    alpn: Arc<[u8]>,
    first_message: Option<Arc<[u8]>>,
    wait: Duration,
}

impl fmt::Debug for Dialler {
    // the first message is a secret: only whether there is one
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Dialler")
            .field("alpn", &String::from_utf8_lossy(&self.alpn))
            .field("first_message", &self.first_message.is_some())
            .field("wait", &self.wait)
            .finish_non_exhaustive()
    }
}

impl Dialler {
    /// Dials from `endpoint` for the protocol `alpn`, the one the other side's acceptor has.
    #[must_use]
    pub fn new(endpoint: Endpoint, alpn: &[u8]) -> Self {
        Self {
            endpoint,
            alpn: alpn.into(),
            first_message: None,
            wait: DIAL_WAIT,
        }
    }

    /// Sends `message` first on every connection: what the other side's gate asks for, such as a secret.
    #[must_use]
    pub fn first_message(mut self, message: &[u8]) -> Self {
        self.first_message = Some(message.into());
        self
    }

    /// Bounds a dial, the gate's answer included, and the opening of each stream; [`DIAL_WAIT`] otherwise.
    ///
    /// In a browser there is no timer here: a dial ends with QUIC's own timeout or the other side's, and the page
    /// bounds it with a timer of its own where it needs less.
    #[must_use]
    pub fn wait(mut self, wait: Duration) -> Self {
        self.wait = wait;
        self
    }

    /// Connects to `address`, sends the first message and waits until the other side lets this one in.
    ///
    /// # Errors
    ///
    /// [`DialError`]: the other side refused, or was not reached in time.
    pub async fn connect(&self, address: impl Into<EndpointAddr>) -> Result<Connected, DialError> {
        let address = address.into();
        within(self.wait, self.dial(address)).await.ok_or(DialError::TimedOut)?
    }

    async fn dial(&self, address: EndpointAddr) -> Result<Connected, DialError> {
        let shown = format!("iroh {}", address.id.fmt_short());
        // the other side opens nothing here
        let transport = QuicTransportConfig::builder()
            .max_concurrent_bidi_streams(VarInt::from_u32(0))
            .max_concurrent_uni_streams(VarInt::from_u32(0))
            .datagram_receive_buffer_size(None)
            .build();
        let options = ConnectOptions::new().with_transport_config(transport);
        let connecting = self
            .endpoint
            .connect_with_opts(address, &self.alpn, options)
            .await
            .map_err(DialError::not_reached)?;
        let connection = connecting.await.map_err(DialError::connecting)?;
        if let Some(message) = &self.first_message {
            // A failed write is no answer yet: the other side stops reading before it says why, and a gate that lets
            // the key in does not read the message at all.
            send_message(&connection, message).await.ok();
        }
        // The credit for a stream is the gate's yes.
        let first = connection.open_bi().await.map_err(|e| DialError::lost(&e))?;
        let dialled = Dialled {
            connection,
            first: Mutex::new(Some(first)),
            shown,
            wait: self.wait,
        };
        Ok(Connected {
            dialled: Arc::new(dialled),
        })
    }

    /// An opener for a WireWeaver client: each stream it opens is the only one of a new connection to `address`.
    ///
    /// A client that reconnects dials again with it. [`Connected::opener`] puts many streams on one connection.
    #[cfg(not(target_family = "wasm"))]
    #[must_use]
    pub fn opener(&self, address: impl Into<EndpointAddr>) -> wire_weaver_client::StreamOpener {
        let (dialler, address) = (self.clone(), address.into());
        wire_weaver_client::StreamOpener::new(&format!("iroh {}", address.id.fmt_short()), move || {
            let (dialler, address) = (dialler.clone(), address.clone());
            async move { dialler.connect(address).await.map_err(io::Error::other)?.stream().await }
        })
    }
}

/// Sends `message` as the one-way stream the gate reads.
async fn send_message(connection: &Connection, message: &[u8]) -> io::Result<()> {
    let mut stream = connection.open_uni().await?;
    stream.write_all(message).await?;
    stream.finish()?;
    Ok(())
}

/// `future`'s output, or `None` when it takes longer than `wait`.
#[cfg(not(target_family = "wasm"))]
async fn within<T>(wait: Duration, future: impl Future<Output = T>) -> Option<T> {
    tokio::time::timeout(wait, future).await.ok()
}

/// `future`'s output: a browser has no timer here.
#[cfg(target_family = "wasm")]
async fn within<T>(_wait: Duration, future: impl Future<Output = T>) -> Option<T> {
    Some(future.await)
}

/// A dialled connection, open while its [`Connected`], an opener or a stream of it lives.
pub(crate) struct Dialled {
    connection: Connection,
    /// The stream whose credit was the gate's yes, for the first who asks.
    first: Mutex<Option<(SendStream, RecvStream)>>,
    shown: String,
    wait: Duration,
}

/// A connection the other side let in.
///
/// It closes once this value, its openers and its streams are dropped.
#[derive(Clone)]
pub struct Connected {
    dialled: Arc<Dialled>,
}

impl fmt::Debug for Connected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connected")
            .field("to", &self.dialled.shown)
            .finish_non_exhaustive()
    }
}

impl Connected {
    /// An opener for WireWeaver clients: each stream it opens is a new stream of this connection.
    ///
    /// It opens none once the connection ended; [`Dialler::opener`] dials again.
    #[cfg(not(target_family = "wasm"))]
    #[must_use]
    pub fn opener(&self) -> wire_weaver_client::StreamOpener {
        let connected = self.clone();
        wire_weaver_client::StreamOpener::new(&self.dialled.shown, move || {
            let connected = connected.clone();
            async move { connected.stream().await }
        })
    }

    /// A new stream of this connection. It waits while the other side has as many open as it allows.
    ///
    /// # Errors
    ///
    /// The connection ended, or no stream was free within the dialler's wait.
    ///
    /// # Panics
    ///
    /// Only when another thread panicked while it took a stream.
    pub async fn stream(&self) -> io::Result<Stream> {
        let first = self
            .dialled
            .first
            .lock()
            .expect("no thread panics while it takes the first stream")
            .take();
        let (send, recv) = match first {
            Some(first) => first,
            None => within(self.dialled.wait, self.dialled.connection.open_bi())
                .await
                .ok_or(io::ErrorKind::TimedOut)?
                .map_err(|e| io::Error::other(DialError::lost(&e)))?,
        };
        Ok(LinkStream::dialled(send, recv, Arc::clone(&self.dialled)))
    }

    /// The connection itself, for its paths, round trip and statistics.
    #[must_use]
    pub fn connection(&self) -> &Connection {
        &self.dialled.connection
    }

    /// Why the other side closed the connection; `None` while it is open, and when it ended another way.
    #[must_use]
    pub fn close_reason(&self) -> Option<CloseReason> {
        self.dialled
            .connection
            .close_reason()
            .as_ref()
            .and_then(CloseReason::of)
    }
}

/// Why a dial gave no connection.
#[derive(Debug)]
pub enum DialError {
    /// The other side closed the connection.
    Closed(CloseReason),
    /// The other side did not answer in time.
    TimedOut,
    /// The other side was not reached, or the connection was lost.
    NotReached(Box<dyn std::error::Error + Send + Sync>),
}

impl DialError {
    fn not_reached(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::NotReached(Box::new(error))
    }

    fn lost(error: &iroh::endpoint::ConnectionError) -> Self {
        CloseReason::of(error).map_or_else(|| Self::not_reached(error.clone()), Self::Closed)
    }

    fn connecting(error: iroh::endpoint::ConnectingError) -> Self {
        match &error {
            iroh::endpoint::ConnectingError::ConnectionError { source, .. } => Self::lost(source),
            _ => Self::not_reached(error),
        }
    }
}

impl fmt::Display for DialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed(reason) => reason.fmt(f),
            Self::TimedOut => f.write_str("the other side did not answer in time"),
            Self::NotReached(_) => f.write_str("the other side was not reached"),
        }
    }
}

impl std::error::Error for DialError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::NotReached(e) => Some(&**e),
            Self::Closed(_) | Self::TimedOut => None,
        }
    }
}
