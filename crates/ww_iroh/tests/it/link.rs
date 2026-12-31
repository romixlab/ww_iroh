//! Calls over the link, and its end.

use std::time::Duration;

use greeter::GreeterClient;
use wire_weaver::PeerKey;
use ww_iroh::{Bounds, CloseReason, DialError, Dialler};

use crate::kit::{Node, Rule, address, endpoint, key, run, served, until};

async fn greets(client: &GreeterClient) {
    let greeting = client.greet("Ada".to_owned()).call().await.expect("greets");
    assert_eq!(greeting.text, "Hello, Ada!");
}

async fn caller(client: &GreeterClient) -> PeerKey {
    PeerKey(client.caller().call().await.expect("answers"))
}

#[test]
fn two_endpoints_call_each_other() {
    run(async {
        let (a, a_listener) = Node::start(1, Rule::No, Bounds::DEFAULT).await;
        let (b, b_listener) = Node::start(2, Rule::No, Bounds::DEFAULT).await;
        a.gate.set(key(&b.endpoint), Rule::Yes);
        b.gate.set(key(&a.endpoint), Rule::Yes);
        served(
            a_listener,
            served(b_listener, async {
                let (to_a, to_b) = (a.client(&b.endpoint).await, b.client(&a.endpoint).await);
                greets(&to_a).await;
                greets(&to_b).await;
                assert_eq!(
                    caller(&to_a).await,
                    key(&b.endpoint),
                    "the server sees the key the peer proved"
                );
                assert_eq!(caller(&to_b).await, key(&a.endpoint));
            }),
        )
        .await;
    });
}

#[test]
fn clients_share_a_connection_until_the_last_one_is_dropped() {
    run(async {
        let (node, listener) = Node::start(1, Rule::Yes, Bounds::DEFAULT).await;
        served(listener, async {
            let peer = endpoint(2).await;
            let connected = node.dial(&peer).await.unwrap();
            let first = GreeterClient::connect(connected.opener()).await.unwrap();
            let second = GreeterClient::connect(connected.opener()).await.unwrap();
            drop(connected);
            greets(&first).await;
            greets(&second).await;
            let guests = node.link.guests();
            assert_eq!(
                guests.iter().map(|g| g.key).collect::<Vec<_>>(),
                [key(&peer)],
                "one connection for both"
            );
            drop((first, second, guests));
            until(|| node.link.guests().is_empty()).await;
        })
        .await;
    });
}

#[test]
fn an_ended_guest_loses_its_streams_and_the_others_stay() {
    run(async {
        let (node, listener) = Node::start(1, Rule::Yes, Bounds::DEFAULT).await;
        served(listener, async {
            let (guest, other) = (endpoint(2).await, endpoint(3).await);
            let connected = node.dial(&guest).await.unwrap();
            let client = GreeterClient::connect(connected.opener()).await.unwrap();
            let stays = node.client(&other).await;
            greets(&client).await;

            node.gate.set(key(&guest), Rule::No);
            assert_eq!(node.link.end(&key(&guest)), 1);
            connected.connection().closed().await;
            assert_eq!(connected.close_reason(), Some(CloseReason::Ended));
            client
                .greet("Ada".to_owned())
                .call()
                .await
                .expect_err("its stream ended");
            until(|| node.link.guests().len() == 1).await;

            greets(&stays).await;
            let refused = node.refuses(node.dial(&guest)).await;
            assert!(
                matches!(refused, DialError::Closed(CloseReason::Refused)),
                "{refused:?}"
            );
        })
        .await;
    });
}

#[test]
fn a_peer_ended_before_the_gate_decided_is_refused() {
    run(async {
        let (node, _listener) = Node::start(1, Rule::Held, Bounds::DEFAULT).await;
        let peer = endpoint(2).await;
        let end = async {
            // the key is known once the gate is asked
            until(|| node.link.end(&key(&peer)) == 1).await;
        };
        let (refused, ()) = tokio::join!(node.refuses(node.dial(&peer)), end);
        assert!(
            matches!(refused, DialError::Closed(CloseReason::Refused)),
            "{refused:?}"
        );
        until(|| node.gate.refusals().len() == 1).await;
        assert_eq!(node.gate.refusals()[0].1, "Ended");
        node.gate.open();
        assert!(node.link.guests().is_empty(), "a yes that comes later lets nobody in");
    });
}

#[test]
fn a_stopped_link_closes_its_connections_and_takes_no_more() {
    run(async {
        let (node, _listener) = Node::start(1, Rule::Yes, Bounds::DEFAULT).await;
        let peer = endpoint(2).await;
        let connected = node.dial(&peer).await.unwrap();
        until(|| node.link.guests().len() == 1).await;
        node.link.stop().await;
        connected.connection().closed().await;
        assert_eq!(connected.close_reason(), Some(CloseReason::Stopping));
    });
}

#[test]
fn a_dropped_link_closes_its_connections() {
    run(async {
        let (node, _listener) = Node::start(1, Rule::Yes, Bounds::DEFAULT).await;
        let peer = endpoint(2).await;
        let connected = node.dial(&peer).await.unwrap();
        drop(node.link);
        connected.connection().closed().await;
        assert_eq!(connected.close_reason(), Some(CloseReason::Stopping));
    });
}

#[test]
fn another_protocol_is_not_served() {
    run(async {
        let (node, _listener) = Node::start(1, Rule::Yes, Bounds::DEFAULT).await;
        let peer = endpoint(2).await;
        let other = Dialler::new(peer, b"other/1").connect(address(&node.endpoint)).await;
        assert!(matches!(other, Err(DialError::NotReached(_))), "{other:?}");
        assert!(node.link.guests().is_empty());
        until(|| node.link.unproven() == 0).await;
    });
}

#[test]
fn a_dial_that_nobody_answers_ends() {
    run(async {
        let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let (peer, absent) = (endpoint(2).await, endpoint(3).await);
        let address = iroh::EndpointAddr::new(absent.id()).with_ip_addr(silent.local_addr().unwrap());
        let dialled = Dialler::new(peer, b"greeter/1")
            .wait(Duration::from_millis(100))
            .connect(address)
            .await;
        assert!(matches!(dialled, Err(DialError::TimedOut)), "{dialled:?}");
    });
}
