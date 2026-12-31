//! The kit of the tests: loopback endpoints, a clock moved by hand and a gate that answers as it is told.

use std::collections::BTreeMap;
use std::future::Future;
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use greeter::GreeterClient;
use iroh::endpoint::{RelayMode, presets};
use iroh::{Endpoint, EndpointAddr, SecretKey};
use tokio::sync::watch;
use wire_weaver::PeerKey;
use wire_weaver_server::Listener;
use ww_iroh::{
    Acceptor, Answer, Bounds, Clock, Connected, DialError, Dialler, Gate, GateError, KeyAnswer, Link, Refused, Sleep,
    defaults, same_secret,
};

pub const ALPN: &[u8] = b"greeter/1";
pub const SECRET: &[u8] = b"correct horse";

/// Runs `test` on real sockets; a test that waits for something that never comes fails after a minute.
pub fn run(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(60), test)
            .await
            .expect("the test ends within a minute");
    });
}

/// Waits until `done` holds; the test's minute bounds it.
pub async fn until(mut done: impl FnMut() -> bool) {
    while !done() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// An endpoint on a loopback socket, with no relay and no address lookup.
pub async fn endpoint(seed: u8) -> Endpoint {
    Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .secret_key(SecretKey::from_bytes(&[seed; 32]))
        .clear_ip_transports()
        .bind_addr((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .bind()
        .await
        .unwrap()
}

pub fn address(endpoint: &Endpoint) -> EndpointAddr {
    endpoint
        .bound_sockets()
        .into_iter()
        .fold(EndpointAddr::new(endpoint.id()), EndpointAddr::with_ip_addr)
}

/// A dialler for the protocol the nodes of the tests serve.
pub fn dialler(from: &Endpoint) -> Dialler {
    Dialler::new(from.clone(), ALPN)
}

pub fn key(endpoint: &Endpoint) -> PeerKey {
    PeerKey(*endpoint.id().as_bytes())
}

/// A clock that stands still until the test moves it.
#[derive(Debug, Clone, Default)]
pub struct ManualClock(Arc<ClockState>);

#[derive(Debug, Default)]
struct ClockState {
    now: watch::Sender<Duration>,
    waiting: Mutex<Vec<Duration>>,
}

impl ManualClock {
    pub fn advance(&self, by: Duration) {
        self.0.now.send_modify(|now| *now += by);
    }

    /// How many waits of exactly `duration` are being waited for.
    pub fn waiting(&self, duration: Duration) -> usize {
        self.0
            .waiting
            .lock()
            .unwrap()
            .iter()
            .filter(|d| **d == duration)
            .count()
    }
}

/// A wait in [`ClockState::waiting`] while it is polled.
struct Waiting(Arc<ClockState>, Duration);

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut waiting = self.0.waiting.lock().unwrap();
        let at = waiting.iter().position(|d| *d == self.1).unwrap();
        waiting.swap_remove(at);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Duration {
        *self.0.now.borrow()
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        let (state, at) = (Arc::clone(&self.0), self.now() + duration);
        Box::pin(async move {
            state.waiting.lock().unwrap().push(duration);
            let waiting = Waiting(state, duration);
            waiting.0.now.subscribe().wait_for(|now| *now >= at).await.unwrap();
        })
    }
}

/// What the gate does with a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rule {
    Yes,
    No,
    /// Yes once the test opens the gate.
    Held,
    Fail,
    Panic,
    /// The first message is to be [`SECRET`].
    Secret,
    /// The first message is asked for, and the gate then fails, panics or waits.
    MessageFail,
    MessagePanic,
    MessageHeld,
}

/// A gate that answers as its state says; the clones share the state.
#[derive(Clone)]
pub struct TestGate(Arc<GateState>);

struct GateState {
    others: Rule,
    rules: Mutex<BTreeMap<[u8; 32], Rule>>,
    open: watch::Sender<bool>,
    asked: Mutex<Vec<PeerKey>>,
    messages: Mutex<Vec<Vec<u8>>>,
    refusals: Mutex<Vec<(PeerKey, String, Duration)>>,
    clock: ManualClock,
}

impl TestGate {
    pub fn set(&self, key: PeerKey, rule: Rule) {
        self.0.rules.lock().unwrap().insert(key.0, rule);
    }

    /// Lets in all that [`Rule::Held`] holds.
    pub fn open(&self) {
        self.0.open.send_replace(true);
    }

    /// The keys the gate was asked about: the handshake of each was over by then.
    pub fn asked(&self) -> Vec<PeerKey> {
        self.0.asked.lock().unwrap().clone()
    }

    /// The first messages the gate was asked about.
    pub fn messages(&self) -> Vec<Vec<u8>> {
        self.0.messages.lock().unwrap().clone()
    }

    /// Whom the link told the gate it refused, why and when.
    pub fn refusals(&self) -> Vec<(PeerKey, String, Duration)> {
        self.0.refusals.lock().unwrap().clone()
    }

    fn rule(&self, key: &PeerKey) -> Rule {
        self.0
            .rules
            .lock()
            .unwrap()
            .get(&key.0)
            .copied()
            .unwrap_or(self.0.others)
    }

    async fn opened(&self) {
        self.0.open.subscribe().wait_for(|open| *open).await.unwrap();
    }
}

impl Gate for TestGate {
    async fn by_key(&self, key: &PeerKey) -> Result<KeyAnswer, GateError> {
        self.0.asked.lock().unwrap().push(*key);
        match self.rule(key) {
            Rule::Yes => Ok(KeyAnswer::Yes),
            Rule::No => Ok(KeyAnswer::No),
            Rule::Held => {
                self.opened().await;
                Ok(KeyAnswer::Yes)
            }
            Rule::Fail => Err("the list is gone".into()),
            Rule::Panic => panic!("the gate of the test panics on purpose"),
            Rule::Secret | Rule::MessageFail | Rule::MessagePanic | Rule::MessageHeld => Ok(KeyAnswer::AskMessage),
        }
    }

    async fn by_message(&self, key: &PeerKey, message: &[u8]) -> Result<Answer, GateError> {
        self.0.messages.lock().unwrap().push(message.to_vec());
        match self.rule(key) {
            Rule::MessageFail => Err("the secrets are gone".into()),
            Rule::MessagePanic => panic!("the gate of the test panics on purpose"),
            Rule::MessageHeld => {
                self.opened().await;
                Ok(Answer::Yes)
            }
            _ if same_secret(message, SECRET) => Ok(Answer::Yes),
            _ => Ok(Answer::No),
        }
    }

    fn refused(&self, key: &PeerKey, why: &Refused) {
        self.0
            .refusals
            .lock()
            .unwrap()
            .push((*key, format!("{why:?}"), self.0.clock.now()));
    }
}

/// An accepting endpoint with its gate and its clock.
pub struct Node {
    pub endpoint: Endpoint,
    pub link: Link,
    pub gate: TestGate,
    pub clock: ManualClock,
}

impl Node {
    /// A node whose gate does `others` with every key it has no other rule for, and its listener.
    pub async fn start(seed: u8, others: Rule, bounds: Bounds) -> (Self, impl Listener<Error: std::fmt::Debug>) {
        let (endpoint, clock) = (endpoint(seed).await, ManualClock::default());
        let gate = TestGate(Arc::new(GateState {
            others,
            rules: Mutex::default(),
            open: watch::Sender::new(false),
            asked: Mutex::default(),
            messages: Mutex::default(),
            refusals: Mutex::default(),
            clock: clock.clone(),
        }));
        let (link, listener) = Acceptor::new(endpoint.clone(), ALPN, gate.clone())
            .bounds(bounds)
            .clock(clock.clone())
            .start()
            .unwrap();
        (
            Self {
                endpoint,
                link,
                gate,
                clock,
            },
            listener,
        )
    }

    pub async fn dial(&self, from: &Endpoint) -> Result<Connected, DialError> {
        dialler(from).connect(address(&self.endpoint)).await
    }

    /// A greeter client on a connection of its own.
    pub async fn client(&self, from: &Endpoint) -> GreeterClient {
        GreeterClient::connect(dialler(from).opener(address(&self.endpoint)))
            .await
            .expect("connects")
    }

    /// Awaits `dial`, moving the clock past the wait of the refusal once the link holds it back.
    pub async fn refuses(&self, dial: impl Future<Output = Result<Connected, DialError>>) -> DialError {
        let hold = async {
            until(|| self.clock.waiting(defaults::REFUSAL_WAIT) > 0).await;
            self.clock.advance(defaults::REFUSAL_WAIT);
        };
        let (dialled, ()) = tokio::join!(dial, hold);
        dialled.expect_err("refused")
    }
}

/// Runs `test` while the greeter is served on `listener`.
pub async fn served<L: Listener>(listener: L, test: impl Future<Output = ()>)
where
    L::Error: std::fmt::Debug,
{
    tokio::select! {
        ended = Box::pin(greeter::serve(listener, Bounds::DEFAULT.streams_total_max())) => {
            panic!("the server ended: {ended:?}")
        }
        () = Box::pin(test) => {}
    }
}
