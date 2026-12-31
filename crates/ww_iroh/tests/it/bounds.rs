//! Each bound, hit.

use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::future::join_all;
use greeter::GreeterClient;
use iroh::{Endpoint, EndpointAddr};
use ww_iroh::{Acceptor, Bounds, BoundsError, CloseReason, Connected, DialError, Dialler, defaults};

use crate::kit::{ALPN, Node, Rule, SECRET, address, dialler, endpoint, key, run, served, until};

fn assert_busy(dialled: &Result<Connected, DialError>) {
    assert!(
        matches!(dialled, Err(DialError::Closed(CloseReason::Busy))),
        "{dialled:?}"
    );
}

/// A dial that goes on by itself.
fn dialling(node: &Node, from: &Endpoint) -> tokio::task::JoinHandle<Result<Connected, DialError>> {
    let (caller, to) = (dialler(from).wait(Duration::from_secs(60)), address(&node.endpoint));
    tokio::spawn(async move { caller.connect(to).await })
}

#[test]
fn connections_at_once() {
    run(async {
        let bounds = Bounds {
            connections_max: 1,
            ..Bounds::DEFAULT
        };
        let (node, _listener) = Node::start(1, Rule::Yes, bounds).await;
        let (first, second) = (endpoint(2).await, endpoint(3).await);
        let connected = node.dial(&first).await.unwrap();
        assert_busy(&node.dial(&second).await);
        drop(connected);
        until(|| node.link.guests().is_empty()).await;
        node.dial(&second).await.expect("the place is free");
    });
}

#[test]
fn connections_at_once_when_the_gate_lets_several_in() {
    run(async {
        let bounds = Bounds {
            connections_max: 1,
            ..Bounds::DEFAULT
        };
        let (node, _listener) = Node::start(1, Rule::Held, bounds).await;
        let dials = [dialling(&node, &endpoint(2).await), dialling(&node, &endpoint(3).await)];
        until(|| node.link.unproven() == 2).await;
        node.gate.open();
        let dialled: Vec<_> = join_all(dials).await.into_iter().map(Result::unwrap).collect();
        let (let_in, busy): (Vec<_>, Vec<_>) = dialled.into_iter().partition(Result::is_ok);
        assert_eq!((let_in.len(), busy.len()), (1, 1));
        assert_busy(&busy[0]);
    });
}

#[test]
fn connections_of_one_key() {
    run(async {
        let bounds = Bounds {
            connections_per_peer_max: 2,
            ..Bounds::DEFAULT
        };
        let (node, _listener) = Node::start(1, Rule::Yes, bounds).await;
        let (greedy, other) = (endpoint(2).await, endpoint(3).await);
        let _held = [node.dial(&greedy).await.unwrap(), node.dial(&greedy).await.unwrap()];
        assert_busy(&node.dial(&greedy).await);
        node.dial(&other).await.expect("another key has its own share");
    });
}

#[test]
fn unproven_connections_at_once_and_their_time() {
    run(async {
        // every peer of this test is on one address
        let bounds = Bounds {
            unproven_per_peer_max: u16::MAX,
            ..Bounds::DEFAULT
        };
        let (node, _listener) = Node::start(1, Rule::Held, bounds).await;
        let peer = endpoint(2).await;
        node.gate.set(key(&peer), Rule::Yes);
        let slow = endpoint(3).await;
        let dials: Vec<_> = (0..defaults::UNPROVEN_MAX).map(|_| dialling(&node, &slow)).collect();
        until(|| node.link.unproven() == usize::from(defaults::UNPROVEN_MAX)).await;
        assert_busy(&node.dial(&peer).await);

        until(|| node.gate.asked().len() == dials.len()).await;
        node.clock.advance(defaults::UNPROVEN_WAIT);
        until(|| node.link.unproven() == 0).await;
        node.dial(&peer).await.expect("the places are free");
        for dial in dials {
            let late = dial.await.unwrap();
            assert!(matches!(late, Err(DialError::Closed(CloseReason::Refused))), "{late:?}");
        }
    });
}

/// Passes what reaches it on to `to` and never an answer back, as for a sender with a forged address: where it is
/// reached and how many packets it passed.
fn one_way(to: SocketAddr) -> (SocketAddr, Arc<AtomicUsize>) {
    let (inside, outside) = (
        UdpSocket::bind("127.0.0.1:0").unwrap(),
        UdpSocket::bind("127.0.0.1:0").unwrap(),
    );
    let (at, passed) = (inside.local_addr().unwrap(), Arc::new(AtomicUsize::new(0)));
    let count = Arc::clone(&passed);
    // ends with the process of the test
    thread::spawn(move || {
        let mut packet = [0; 2048];
        while let Ok(len) = inside.recv(&mut packet) {
            outside.send_to(&packet[..len], to).unwrap();
            count.fetch_add(1, Ordering::SeqCst);
        }
    });
    (at, passed)
}

#[test]
fn forged_addresses_take_half_of_the_unproven_places() {
    run(async {
        let bounds = Bounds {
            unproven_max: 4,
            unproven_per_peer_max: 4,
            ..Bounds::DEFAULT
        };
        let (node, _listener) = Node::start(1, Rule::Yes, bounds).await;
        let (forger, honest) = (endpoint(2).await, endpoint(3).await);
        let to = node.endpoint.bound_sockets()[0];
        let mut dials = Vec::new();
        for _ in 0..6 {
            let (at, passed) = one_way(to);
            let (caller, to) = (dialler(&forger), EndpointAddr::new(node.endpoint.id()).with_ip_addr(at));
            dials.push(tokio::spawn(async move {
                caller.wait(Duration::from_secs(60)).connect(to).await
            }));
            until(|| passed.load(Ordering::SeqCst) > 0).await;
        }
        until(|| node.link.unproven() == 2).await;
        node.dial(&honest)
            .await
            .expect("the other half is for senders that receive at their address");
        assert_eq!(node.link.unproven(), 2);
        dials.iter().for_each(tokio::task::JoinHandle::abort);
    });
}

#[test]
fn unproven_connections_of_one_sender() {
    run(async {
        let bounds = Bounds {
            unproven_per_peer_max: 2,
            ..Bounds::DEFAULT
        };
        let (node, _listener) = Node::start(1, Rule::Held, bounds).await;
        let greedy = endpoint(2).await;
        let dials = [dialling(&node, &greedy), dialling(&node, &greedy)];
        until(|| node.link.unproven() == 2).await;
        assert_busy(&node.dial(&greedy).await);
        node.gate.open();
        for dial in dials {
            dial.await.unwrap().expect("let in");
        }
    });
}

#[test]
fn the_first_message() {
    run(async {
        let max = u32::try_from(SECRET.len()).unwrap();
        let bounds = Bounds {
            first_message_max: exact_units::Bytes::new(max),
            ..Bounds::DEFAULT
        };
        let (node, _listener) = Node::start(1, Rule::Secret, bounds).await;
        let peer = endpoint(2).await;
        let caller = dialler(&peer);
        caller
            .clone()
            .first_message(SECRET)
            .connect(address(&node.endpoint))
            .await
            .expect("as long as allowed");
        let long = caller.first_message(&[SECRET, b"!"].concat());
        let refused = node.refuses(long.connect(address(&node.endpoint))).await;
        assert!(
            matches!(refused, DialError::Closed(CloseReason::Refused)),
            "{refused:?}"
        );
        until(|| node.gate.refusals().len() == 1).await;
        assert_eq!(node.gate.refusals()[0].1, "TooLong");
        assert_eq!(
            node.gate.messages(),
            [SECRET],
            "the gate is not asked about the long one"
        );
    });
}

#[test]
fn streams_of_a_connection() {
    run(async {
        let bounds = Bounds {
            streams_max: 2,
            ..Bounds::DEFAULT
        };
        let (node, listener) = Node::start(1, Rule::Yes, bounds).await;
        served(listener, async {
            let peer = endpoint(2).await;
            let connected = node.dial(&peer).await.unwrap();
            let first = GreeterClient::connect(connected.opener()).await.unwrap();
            let _second = GreeterClient::connect(connected.opener()).await.unwrap();
            let mut third = Box::pin(connected.connection().open_bi());
            assert!((&mut third).now_or_never().is_none(), "two are open");
            drop(first);
            third.await.expect("a stream ended");
        })
        .await;
    });
}

#[test]
fn streams_of_one_key_that_wait_for_their_opening() {
    run(async {
        let bounds = Bounds {
            streams_max: 64,
            ..Bounds::DEFAULT
        };
        let (node, listener) = Node::start(1, Rule::Yes, bounds).await;
        served(listener, async {
            let (greedy, other) = (endpoint(2).await, endpoint(3).await);
            let connected = node.dial(&greedy).await.unwrap();
            // more than the listener opens at once for everybody; none ever says what it opens
            let mut silent = Vec::new();
            for _ in 0..wire_weaver_server::byte_stream::HANDSHAKES_MAX * 2 {
                let (mut send, recv) = connected.connection().open_bi().await.unwrap();
                send.write_all(b"W").await.unwrap();
                silent.push((send, recv));
            }
            let guest = node.link.guests().remove(0);
            until(|| guest.connection.stats().frame_rx.stream >= u64::try_from(silent.len()).unwrap()).await;
            // the clock stands still, so no opening times out: only the bound leaves room
            let client = node.client(&other).await;
            client.greet("Ada".to_owned()).call().await.expect("greets");
        })
        .await;
    });
}

#[test]
fn the_size_of_a_message() {
    run(async {
        let bounds = Bounds {
            message_max: exact_units::Bytes::new(1024),
            ..Bounds::DEFAULT
        };
        let (node, listener) = Node::start(1, Rule::Yes, bounds).await;
        served(listener, async {
            let peer = endpoint(2).await;
            let client = node.client(&peer).await;
            client
                .greet("a".repeat(512))
                .call()
                .await
                .expect("a message within the bound");
            client
                .greet("a".repeat(2048))
                .call()
                .await
                .expect_err("a longer one ends its stream");
            let again = node.client(&peer).await;
            again
                .greet("Ada".to_owned())
                .call()
                .await
                .expect("the peer itself is not ended");
        })
        .await;
    });
}

#[test]
fn the_time_without_a_stream() {
    run(async {
        let (node, listener) = Node::start(1, Rule::Yes, Bounds::DEFAULT).await;
        served(listener, async {
            let peer = endpoint(2).await;
            let connected = node.dial(&peer).await.unwrap();
            let client = GreeterClient::connect(connected.opener()).await.unwrap();
            client.greet("Ada".to_owned()).call().await.expect("greets");
            assert_eq!(node.clock.waiting(defaults::IDLE_MAX), 0, "a stream is open");
            drop(client);
            until(|| node.clock.waiting(defaults::IDLE_MAX) == 1).await;
            node.clock.advance(defaults::IDLE_MAX);
            connected.connection().closed().await;
            assert_eq!(connected.close_reason(), Some(CloseReason::Idle));
        })
        .await;
    });
}

#[test]
fn the_time_without_a_packet() {
    run(async {
        let bounds = Bounds {
            idle_max: Duration::from_secs(1),
            ..Bounds::DEFAULT
        };
        let (node, _listener) = Node::start(1, Rule::Yes, bounds).await;
        let to = address(&node.endpoint);
        let (connected, gone) = tokio::sync::oneshot::channel();
        // a peer whose runtime vanishes with all of its tasks sends no goodbye
        let peer = thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let held = runtime.block_on(async {
                let endpoint = endpoint(2).await;
                let held = Dialler::new(endpoint.clone(), ALPN).connect(to).await.unwrap();
                (endpoint, held)
            });
            runtime.shutdown_background();
            connected.send(()).unwrap();
            held
        });
        gone.await.unwrap();
        // the link's clock stands still: QUIC notices it
        until(|| node.link.guests().is_empty() && node.link.unproven() == 0).await;
        drop(peer.join().unwrap());
    });
}

#[test]
fn new_bounds_hold_for_the_next_connection() {
    run(async {
        let (node, listener) = Node::start(1, Rule::Yes, Bounds::DEFAULT).await;
        served(listener, async {
            let peer = endpoint(2).await;
            let client = node.client(&peer).await;
            let lower = Bounds {
                connections_per_peer_max: 1,
                ..Bounds::DEFAULT
            };
            node.link.set_bounds(lower).unwrap();
            assert_busy(&node.dial(&peer).await);
            client
                .greet("Ada".to_owned())
                .call()
                .await
                .expect("the open connection stays");

            let message = Bounds {
                message_max: exact_units::Bytes::new(1),
                ..lower
            };
            assert!(matches!(
                node.link.set_bounds(message),
                Err(BoundsError::MessageMaxFixed)
            ));
            assert_eq!(node.link.bounds(), lower, "refused bounds change nothing");
        })
        .await;
    });
}

#[test]
fn an_idle_time_quic_does_not_carry_is_refused() {
    run(async {
        let endpoint = endpoint(1).await;
        let (node, _listener) = Node::start(2, Rule::No, Bounds::DEFAULT).await;
        let bounds = Bounds {
            idle_max: Duration::MAX,
            ..Bounds::DEFAULT
        };
        let started = Acceptor::new(endpoint, ALPN, node.gate.clone()).bounds(bounds).start();
        assert!(matches!(started, Err(BoundsError::IdleTooLong(_))));
    });
}
