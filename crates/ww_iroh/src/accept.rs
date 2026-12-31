//! The accepting side: connections of one protocol, each past the gate and within the bounds before its streams reach
//! the WireWeaver listener.

use core::fmt;
use core::future::{Future, pending};
use core::time::Duration;
use std::sync::{Arc, Mutex, MutexGuard};

use exact_units::Bytes;
use iroh::Endpoint;
use iroh::endpoint::{Connection, Incoming, ReadToEndError, ServerConfig, VarInt};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use wire_weaver::{Peer, PeerKey};
use wire_weaver_server::byte_stream::{
    HandedIn, PreambleFraming, QUEUED_MAX, StreamListener, StreamSender, handed_in, listen,
};

use crate::bounds::{Bounds, BoundsError, CONNECTION_WINDOW};
use crate::clock::{Clock, LinkClock, Sleep, SystemClock};
use crate::close;
use crate::gate::{Answer, Gate, KeyAnswer, Refused, ask};
use crate::places::{Place, Places};
use crate::stream::{LinkStream, Stream};

/// Makes the accepting side of an endpoint: [`start`](Self::start) it once it is set up.
pub struct Acceptor<G> {
    endpoint: Endpoint,
    alpn: Vec<u8>,
    gate: Arc<G>,
    bounds: Bounds,
    version: String,
    clock: Arc<dyn Clock>,
}

impl<G> fmt::Debug for Acceptor<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Acceptor")
            .field("alpn", &String::from_utf8_lossy(&self.alpn))
            .field("bounds", &self.bounds)
            .finish_non_exhaustive()
    }
}

impl<G: Gate> Acceptor<G> {
    /// Accepts on `endpoint` the connections of the protocol `alpn` that `gate` lets in, within [`Bounds::DEFAULT`].
    ///
    /// The link takes every connection that reaches the endpoint and refuses those of other protocols, so nothing else
    /// may accept on it.
    #[must_use]
    pub fn new(endpoint: Endpoint, alpn: &[u8], gate: G) -> Self {
        Self {
            endpoint,
            alpn: alpn.to_vec(),
            gate: Arc::new(gate),
            bounds: Bounds::DEFAULT,
            version: String::from_utf8_lossy(alpn).into_owned(),
            clock: Arc::new(SystemClock::new()),
        }
    }

    /// Sets the bounds.
    #[must_use]
    pub fn bounds(mut self, bounds: Bounds) -> Self {
        self.bounds = bounds;
        self
    }

    /// Sets the version a WireWeaver client is told when its API is not served here; the protocol name otherwise.
    #[must_use]
    pub fn version(mut self, version: &str) -> Self {
        version.clone_into(&mut self.version);
        self
    }

    /// Times the bounds with `clock`, for a test; the system's time otherwise.
    #[must_use]
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Starts accepting. Serve the API on the listener with `wire_weaver_server`, one server for each service of it.
    ///
    /// The link stops when the [`Link`] is dropped. The endpoint stays open and is the program's to close.
    ///
    /// # Errors
    ///
    /// [`BoundsError`]: the bounds are not taken, and nothing is started.
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime.
    #[expect(
        clippy::type_complexity,
        reason = "wire_weaver's listener, whose last parameter has no name"
    )]
    pub fn start(
        self,
    ) -> Result<
        (
            Link,
            StreamListener<HandedIn<Stream>, PreambleFraming, LinkClock, impl Future<Output = ()> + use<G>>,
        ),
        BoundsError,
    > {
        let shared = Arc::new(Shared {
            current: Mutex::new(Current::new(&self.endpoint, &self.alpn, self.bounds)?),
            endpoint: self.endpoint,
            alpn: self.alpn,
            places: Arc::new(Places::default()),
            clock: self.clock,
            stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
        });
        let (sender, streams) = handed_in(QUEUED_MAX);
        let message_max = usize::try_from(self.bounds.message_max.get()).unwrap_or(usize::MAX);
        let listener = listen(
            streams,
            PreambleFraming::new(&self.version, message_max),
            LinkClock::new(&shared.clock),
        );
        shared.tasks.spawn(accept(Arc::clone(&shared), self.gate, sender));
        Ok((Link { shared }, listener))
    }
}

/// The accepting side while it runs. Dropping it closes every connection with [`close::STOPPING`].
pub struct Link {
    shared: Arc<Shared>,
}

impl fmt::Debug for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Link")
            .field("alpn", &String::from_utf8_lossy(&self.shared.alpn))
            .field("guests", &self.shared.places.let_in().len())
            .field("unproven", &self.shared.places.unproven())
            .finish_non_exhaustive()
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.shared.stop.cancel();
    }
}

/// A connection that was let in.
#[derive(Debug, Clone)]
pub struct Guest {
    /// The key the handshake proved.
    pub key: PeerKey,
    /// The connection, for its paths, round trip and statistics. End it with [`Link::end`], which gives the peer the
    /// reason.
    pub connection: Connection,
}

impl Link {
    /// The connections that are let in now, oldest first; a peer with several is there several times.
    #[must_use]
    pub fn guests(&self) -> Vec<Guest> {
        self.shared
            .places
            .let_in()
            .into_iter()
            .map(|(key, connection)| Guest { key, connection })
            .collect()
    }

    /// How many connections are not let in now: in their handshake, waiting for the gate or waiting for their refusal.
    #[must_use]
    pub fn unproven(&self) -> usize {
        self.shared.places.unproven()
    }

    /// Ends every connection of `key` at once, and tells how many. Their streams end with them.
    ///
    /// The peer may dial again and is asked again, so the gate has to refuse it first.
    pub fn end(&self, key: &PeerKey) -> usize {
        self.end_where(|k| k == key)
    }

    /// Ends at once every connection whose key `which` names, and tells how many. Unproven ones are refused.
    ///
    /// After a change of the gate's state this ends all the gate no longer lets in: a connection that is not seen here
    /// is asked after the change.
    pub fn end_where(&self, which: impl Fn(&PeerKey) -> bool) -> usize {
        self.shared.places.end_where(which)
    }

    /// The bounds in force.
    #[must_use]
    pub fn bounds(&self) -> Bounds {
        self.shared.current().bounds
    }

    /// Bounds new connections by `bounds` from now on. An open connection keeps its streams and its idle time, and
    /// counts against the new limits.
    ///
    /// # Errors
    ///
    /// [`BoundsError`]: the bounds in force stay.
    pub fn set_bounds(&self, bounds: Bounds) -> Result<(), BoundsError> {
        if bounds.message_max != self.bounds().message_max {
            return Err(BoundsError::MessageMaxFixed);
        }
        let current = Current::new(&self.shared.endpoint, &self.shared.alpn, bounds)?;
        *self.shared.current() = current;
        Ok(())
    }

    /// Stops accepting, closes every connection with [`close::STOPPING`] and waits until all of them are closed.
    ///
    /// Close the endpoint after it: that sends what is left to send.
    pub async fn stop(self) {
        self.shared.stop.cancel();
        self.shared.tasks.close();
        self.shared.tasks.wait().await;
    }
}

/// What the link and its connections share.
struct Shared {
    endpoint: Endpoint,
    alpn: Vec<u8>,
    current: Mutex<Current>,
    places: Arc<Places<Connection>>,
    clock: Arc<dyn Clock>,
    stop: CancellationToken,
    tasks: TaskTracker,
}

impl Shared {
    fn current(&self) -> MutexGuard<'_, Current> {
        self.current.lock().expect("no thread panics while it holds the bounds")
    }
}

/// The bounds in force, and QUIC's settings for a new connection under them.
#[derive(Clone)]
struct Current {
    bounds: Bounds,
    server: Arc<ServerConfig>,
}

impl Current {
    fn new(endpoint: &Endpoint, alpn: &[u8], bounds: Bounds) -> Result<Self, BoundsError> {
        let transport = bounds.unproven_transport()?;
        let server = endpoint
            .create_server_config_builder(vec![alpn.to_vec()])
            .set_transport_config(transport)
            .build();
        Ok(Self {
            bounds,
            server: Arc::new(server),
        })
    }
}

/// Takes the endpoint's connections until it closes or the link stops.
async fn accept<G: Gate>(shared: Arc<Shared>, gate: Arc<G>, sender: StreamSender<Stream>) {
    loop {
        let incoming = tokio::select! {
            biased;
            () = shared.stop.cancelled() => return,
            incoming = shared.endpoint.accept() => incoming,
        };
        let Some(incoming) = incoming else { return };
        let Current { bounds, server } = shared.current().clone();
        // Past half of the places a sender first shows that it receives at its address. It costs one round trip and
        // keeps nothing here.
        let crowded = shared.places.unproven() * 2 >= usize::from(bounds.unproven_max);
        if crowded && !incoming.remote_addr_validated() {
            // it fails only for an address that is validated
            incoming.retry().ok();
            continue;
        }
        // Full: refused before any work for its handshake.
        let Ok(place) = shared
            .places
            .enter(incoming.remote_addr().into(), &bounds, &shared.stop)
        else {
            incoming.refuse();
            continue;
        };
        let accepted = Accepted {
            place,
            bounds,
            clock: Arc::clone(&shared.clock),
            stop: shared.stop.clone(),
        };
        shared
            .tasks
            .spawn(accepted.run(incoming, server, Arc::clone(&gate), sender.clone()));
    }
}

/// One connection from its first packet to its end.
struct Accepted {
    place: Place<Connection>,
    bounds: Bounds,
    clock: Arc<dyn Clock>,
    stop: CancellationToken,
}

impl Accepted {
    async fn run<G: Gate>(
        self,
        incoming: Incoming,
        server: Arc<ServerConfig>,
        gate: Arc<G>,
        sender: StreamSender<Stream>,
    ) {
        let mut late = self.clock.sleep(self.bounds.unproven_wait);
        let Some(connection) = self.handshake(incoming, server, &mut late).await else {
            return;
        };
        let key = PeerKey(*connection.remote_id().as_bytes());
        // from here on the program can end the connection by its key, so this comes before the gate's first question
        if self.place.proved(key, &connection, &self.bounds).is_err() {
            shut(&connection, close::BUSY);
            return;
        }
        let mut answer_at = self.clock.sleep(self.bounds.refusal_wait);
        let proof = tokio::select! {
            biased;
            () = self.place.cut.cancelled() => Err(Unproven::Refused(Refused::Ended)),
            () = &mut late => Err(Unproven::Refused(Refused::Late)),
            _ = connection.closed() => Err(Unproven::Left),
            proof = self.prove(&connection, &*gate, key, &mut answer_at) => proof,
        };
        match proof {
            Ok(()) => self.serve(&connection, key, sender).await,
            Err(Unproven::Left) => {}
            Err(Unproven::Refused(why)) => {
                self.refuse(&connection, answer_at).await;
                gate.refused(&key, &why);
            }
        }
    }

    /// The connection once its handshake is over; `None` when it failed, took too long or the link stops.
    async fn handshake(&self, incoming: Incoming, server: Arc<ServerConfig>, late: &mut Sleep) -> Option<Connection> {
        let accepting = incoming.accept_with(server).ok()?;
        tokio::select! {
            biased;
            () = self.place.cut.cancelled() => None,
            () = late => None,
            connection = accepting => connection.ok(),
        }
    }

    /// Closes a connection that is not let in at `answer_at`, and frees its place.
    async fn refuse(self, connection: &Connection, answer_at: Sleep) {
        tokio::select! {
            () = answer_at => {}
            () = self.stop.cancelled() => {}
            _ = connection.closed() => {}
        }
        shut(connection, close::REFUSED);
    }

    /// Puts the gate's questions. `answer_at` is when a refusal may go out, counted from the last question.
    async fn prove<G: Gate>(
        &self,
        connection: &Connection,
        gate: &G,
        key: PeerKey,
        answer_at: &mut Sleep,
    ) -> Result<(), Unproven> {
        // each question is made inside the future that is asked, so a panic before its first await is caught too
        match ask(async { gate.by_key(&key).await }).await? {
            KeyAnswer::Yes => return Ok(()),
            KeyAnswer::No => return Err(Refused::ByKey.into()),
            KeyAnswer::AskMessage => {}
        }
        let message = first_message(connection, self.bounds.first_message_max).await;
        *answer_at = self.clock.sleep(self.bounds.refusal_wait);
        let message = message?;
        match ask(async { gate.by_message(&key, &message).await }).await? {
            Answer::Yes => Ok(()),
            Answer::No => Err(Refused::ByMessage.into()),
        }
    }

    /// Hands the streams of a connection the gate let in to the listener, until it ends.
    async fn serve(&self, connection: &Connection, key: PeerKey, mut sender: StreamSender<Stream>) {
        let Ok(openings) = self.place.let_in(key, &self.bounds) else {
            shut(connection, close::BUSY);
            return;
        };
        connection.set_receive_window(VarInt::from_u32(CONNECTION_WINDOW));
        connection.set_max_concurrent_uni_streams(VarInt::from_u32(0));
        connection.set_max_concurrent_bi_streams(VarInt::from_u32(self.bounds.streams_max.into()));
        let open = OpenStreams::default();
        let handing = async {
            loop {
                let Ok((send, recv)) = connection.accept_bi().await else {
                    return None;
                };
                let held = open.enter();
                // never closed: it lives in the link's table and here
                let Ok(opening) = Arc::clone(&openings).acquire_owned().await else {
                    return None;
                };
                let stream = LinkStream::accepted(send, recv, held, opening);
                if sender.serve_stream(stream, Peer::Key(key)).await.is_err() {
                    return Some(close::STOPPING);
                }
            }
        };
        let code = tokio::select! {
            biased;
            () = self.place.cut.cancelled() => {
                Some(if self.stop.is_cancelled() { close::STOPPING } else { close::ENDED })
            }
            code = handing => code,
            () = open.idle(&*self.clock, self.bounds.idle_max) => Some(close::IDLE),
        };
        if let Some(code) = code {
            shut(connection, code);
        }
    }
}

/// Why a connection was not let in.
enum Unproven {
    /// The peer is told no.
    Refused(Refused),
    /// The peer went before it had its answer.
    Left,
}

impl From<Refused> for Unproven {
    fn from(why: Refused) -> Self {
        Self::Refused(why)
    }
}

/// The first message: all of the one-way stream the peer opens, at most `max` long.
async fn first_message(connection: &Connection, max: Bytes<u32>) -> Result<Vec<u8>, Unproven> {
    let mut stream = connection.accept_uni().await.map_err(|_lost| Unproven::Left)?;
    let max = usize::try_from(max.get()).unwrap_or(usize::MAX);
    // spirit-level: allow(unbounded-read) iroh's `read_to_end` takes the bound and fails past it
    match stream.read_to_end(max).await {
        Ok(message) if message.is_empty() => Err(Refused::Malformed.into()),
        Ok(message) => Ok(message),
        Err(ReadToEndError::TooLong) => Err(Refused::TooLong.into()),
        Err(ReadToEndError::Read(_)) if connection.close_reason().is_some() => Err(Unproven::Left),
        Err(ReadToEndError::Read(_)) => Err(Refused::Malformed.into()),
    }
}

/// Closes `connection` with `code`; the text names the code and nothing more.
fn shut(connection: &Connection, code: u32) {
    let reason: &[u8] = match code {
        close::REFUSED => b"refused",
        close::BUSY => b"busy",
        close::ENDED => b"ended",
        close::IDLE => b"idle",
        _ => b"stopping",
    };
    connection.close(VarInt::from_u32(code), reason);
}

/// Counts the open streams of a connection.
struct OpenStreams(watch::Sender<usize>);

impl Default for OpenStreams {
    fn default() -> Self {
        Self(watch::Sender::new(0))
    }
}

impl OpenStreams {
    fn enter(&self) -> OpenStream {
        self.0.send_modify(|open| *open += 1);
        OpenStream(self.0.clone())
    }

    /// Completes once no stream was open for `max`.
    async fn idle(&self, clock: &dyn Clock, max: Duration) {
        let mut open = self.0.subscribe();
        loop {
            // the sender lives as long as `self`
            if open.wait_for(|open| *open == 0).await.is_err() {
                return pending().await;
            }
            tokio::select! {
                () = clock.sleep(max) => return,
                _ = open.wait_for(|open| *open > 0) => {}
            }
        }
    }
}

/// An open stream, counted until it is dropped.
pub(crate) struct OpenStream(watch::Sender<usize>);

impl Drop for OpenStream {
    fn drop(&mut self) {
        self.0.send_modify(|open| *open -= 1);
    }
}
