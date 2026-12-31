//! What the gate decides, and what a refused peer sees of it.

use std::time::Duration;

use futures_util::FutureExt;
use greeter::GreeterClient;
use iroh::Endpoint;
use iroh::endpoint::{Connection, ConnectionError, VarInt};
use ww_iroh::{Bounds, CloseReason, DialError, close, defaults};

use crate::kit::{ALPN, Node, Rule, SECRET, address, dialler, endpoint, key, run, served, until};

fn assert_refused(error: &DialError) {
    assert!(matches!(error, DialError::Closed(CloseReason::Refused)), "{error:?}");
}

/// Why the gate was told that the one refused peer was refused.
async fn the_refusal(node: &Node) -> String {
    until(|| !node.gate.refusals().is_empty()).await;
    let refusals = node.gate.refusals();
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(node.link.guests().is_empty());
    refusals[0].1.clone()
}

/// A connection made without this crate, for what its dialler never does.
async fn raw(node: &Node, from: &Endpoint) -> Connection {
    from.connect(address(&node.endpoint), ALPN)
        .await
        .expect("the handshake asks no gate")
}

/// The code and the text of the refusal `connection` is closed with.
async fn close_of(node: &Node, connection: &Connection) -> (VarInt, Vec<u8>) {
    until(|| node.clock.waiting(defaults::REFUSAL_WAIT) > 0).await;
    node.clock.advance(defaults::REFUSAL_WAIT);
    match connection.closed().await {
        ConnectionError::ApplicationClosed(close) => (close.error_code, close.reason.to_vec()),
        other => panic!("closed by the program: {other:?}"),
    }
}

#[test]
fn a_key_is_let_in_and_its_message_is_not_read() {
    run(async {
        let (node, listener) = Node::start(1, Rule::Yes, Bounds::DEFAULT).await;
        served(listener, async {
            let peer = endpoint(2).await;
            let opener = dialler(&peer)
                .first_message(b"not needed")
                .opener(address(&node.endpoint));
            let client = GreeterClient::connect(opener).await.expect("connects");
            client.greet("Ada".to_owned()).call().await.expect("greets");
            assert_eq!(node.gate.messages(), [b""; 0]);
        })
        .await;
    });
}

#[test]
fn a_secret_lets_in() {
    run(async {
        let (node, listener) = Node::start(1, Rule::Secret, Bounds::DEFAULT).await;
        served(listener, async {
            let peer = endpoint(2).await;
            let opener = dialler(&peer).first_message(SECRET).opener(address(&node.endpoint));
            let client = GreeterClient::connect(opener).await.expect("connects");
            client.greet("Ada".to_owned()).call().await.expect("greets");
            assert_eq!(node.gate.messages(), [SECRET]);
        })
        .await;
    });
}

#[test]
fn a_refused_key_reaches_nothing() {
    run(async {
        let (node, _listener) = Node::start(1, Rule::No, Bounds::DEFAULT).await;
        let peer = endpoint(2).await;
        assert_refused(&node.refuses(node.dial(&peer)).await);
        assert_eq!(the_refusal(&node).await, "ByKey");
        assert_eq!(node.gate.refusals()[0].0, key(&peer));
    });
}

#[test]
fn a_wrong_secret_is_refused() {
    run(async {
        let (node, _listener) = Node::start(1, Rule::Secret, Bounds::DEFAULT).await;
        let peer = endpoint(2).await;
        let caller = dialler(&peer).first_message(b"wrong horse");
        assert_refused(&node.refuses(caller.connect(address(&node.endpoint))).await);
        assert_eq!(the_refusal(&node).await, "ByMessage");
    });
}

#[test]
fn no_stream_opens_before_the_yes() {
    run(async {
        let (node, _listener) = Node::start(1, Rule::Held, Bounds::DEFAULT).await;
        let peer = endpoint(2).await;
        let connection = raw(&node, &peer).await;
        let mut stream = Box::pin(connection.open_bi());
        assert!(
            (&mut stream).now_or_never().is_none(),
            "the handshake gives no credit for a stream"
        );
        assert!(node.link.guests().is_empty());
        node.gate.open();
        stream.await.expect("the yes gives the credit");
        assert_eq!(node.link.guests().len(), 1);
    });
}

#[test]
fn a_message_that_does_not_come_is_late() {
    run(async {
        let (node, _listener) = Node::start(1, Rule::Secret, Bounds::DEFAULT).await;
        let peer = endpoint(2).await;
        let late = async {
            until(|| !node.gate.asked().is_empty()).await;
            node.clock.advance(defaults::UNPROVEN_WAIT);
        };
        let connection = raw(&node, &peer).await;
        let (closed, ()) = tokio::join!(connection.closed(), late);
        assert!(
            matches!(closed, ConnectionError::ApplicationClosed(c) if c.error_code == VarInt::from(close::REFUSED))
        );
        assert_eq!(the_refusal(&node).await, "Late");
    });
}

#[test]
fn a_gate_that_does_not_answer_is_late() {
    for rule in [Rule::Held, Rule::MessageHeld] {
        run(async {
            let (node, _listener) = Node::start(1, rule, Bounds::DEFAULT).await;
            let peer = endpoint(2).await;
            let caller = dialler(&peer).first_message(SECRET);
            let late = async {
                match rule {
                    Rule::MessageHeld => until(|| !node.gate.messages().is_empty()).await,
                    _ => until(|| !node.gate.asked().is_empty()).await,
                }
                node.clock.advance(defaults::UNPROVEN_WAIT);
            };
            let (dialled, ()) = tokio::join!(caller.connect(address(&node.endpoint)), late);
            assert_refused(&dialled.expect_err("refused"));
            assert_eq!(the_refusal(&node).await, "Late");
        });
    }
}

#[test]
fn a_gate_that_fails_or_panics_refuses() {
    let rules = [
        (Rule::Fail, "GateFailed(\"the list is gone\")"),
        (Rule::Panic, "GatePanicked"),
        (Rule::MessageFail, "GateFailed(\"the secrets are gone\")"),
        (Rule::MessagePanic, "GatePanicked"),
    ];
    for (rule, why) in rules {
        run(async {
            let (node, _listener) = Node::start(1, rule, Bounds::DEFAULT).await;
            let peer = endpoint(2).await;
            let caller = dialler(&peer).first_message(SECRET);
            assert_refused(&node.refuses(caller.connect(address(&node.endpoint))).await);
            assert_eq!(the_refusal(&node).await, why);
        });
    }
}

#[test]
fn an_empty_or_broken_off_message_is_malformed() {
    for broken_off in [false, true] {
        run(async {
            let (node, _listener) = Node::start(1, Rule::Secret, Bounds::DEFAULT).await;
            let peer = endpoint(2).await;
            let connection = raw(&node, &peer).await;
            let mut stream = connection.open_uni().await.unwrap();
            if broken_off {
                stream.write_all(SECRET).await.unwrap();
                stream.reset(VarInt::from_u32(0)).unwrap();
            } else {
                stream.finish().unwrap();
            }
            close_of(&node, &connection).await;
            assert_eq!(the_refusal(&node).await, "Malformed");
            assert!(node.gate.messages().is_empty(), "the gate is not asked about it");
        });
    }
}

#[test]
fn every_refusal_looks_the_same_and_takes_the_same_time() {
    run(async {
        let (node, _listener) = Node::start(1, Rule::Secret, Bounds::DEFAULT).await;
        let long = vec![0; usize::try_from(defaults::FIRST_MESSAGE_MAX.get()).unwrap() + 1];
        let cases: [(Rule, &[u8]); 6] = [
            (Rule::No, SECRET),
            (Rule::Secret, b"wrong horse"),
            (Rule::Secret, &long),
            (Rule::Secret, b""),
            (Rule::MessageFail, SECRET),
            (Rule::MessagePanic, SECRET),
        ];
        let mut asked = Vec::new();
        for (seed, (rule, message)) in (2..).zip(cases) {
            let peer = endpoint(seed).await;
            node.gate.set(key(&peer), rule);
            asked.push(ww_iroh::Clock::now(&node.clock));
            let connection = raw(&node, &peer).await;
            let mut stream = connection.open_uni().await.unwrap();
            // the peer stops reading a message that is too long
            stream.write_all(message).await.ok();
            stream.finish().ok();
            let seen = close_of(&node, &connection).await;
            assert_eq!(seen, (VarInt::from(close::REFUSED), b"refused".to_vec()), "{rule:?}");
        }
        until(|| node.gate.refusals().len() == asked.len()).await;
        let took: Vec<Duration> = node
            .gate
            .refusals()
            .iter()
            .zip(&asked)
            .map(|((_, _, at), from)| at.abs_diff(*from))
            .collect();
        assert_eq!(took, vec![defaults::REFUSAL_WAIT; asked.len()]);
    });
}

#[test]
fn a_peer_that_leaves_frees_its_place() {
    run(async {
        let (node, _listener) = Node::start(1, Rule::Held, Bounds::DEFAULT).await;
        let peer = endpoint(2).await;
        let connection = raw(&node, &peer).await;
        until(|| node.link.unproven() == 1).await;
        connection.close(VarInt::from_u32(0), b"");
        until(|| node.link.unproven() == 0).await;
        assert!(node.gate.refusals().is_empty(), "it was not refused");
    });
}
