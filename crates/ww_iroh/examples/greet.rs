//! Both sides of a link in one program: a greeter that lets in who knows a secret, and a caller that knows it.
//!
//! `cargo run --example greet`

use std::error::Error;
use std::net::Ipv4Addr;

use greeter::GreeterClient;
use iroh::endpoint::{RelayMode, presets};
use iroh::{Endpoint, EndpointAddr};
use wire_weaver::PeerKey;
use ww_iroh::{Acceptor, Answer, Bounds, Dialler, Gate, GateError, KeyAnswer, same_secret};

const ALPN: &[u8] = b"greeter/1";
/// A real program makes a random one for each guest.
const SECRET: &[u8] = b"an example, not a secret";

/// Asks every key for the secret.
struct SecretGate;

#[expect(
    clippy::unused_async_trait_impl,
    reason = "a gate may wait for a store; this one has none"
)]
impl Gate for SecretGate {
    async fn by_key(&self, _key: &PeerKey) -> Result<KeyAnswer, GateError> {
        Ok(KeyAnswer::AskMessage)
    }

    async fn by_message(&self, _key: &PeerKey, message: &[u8]) -> Result<Answer, GateError> {
        Ok(if same_secret(message, SECRET) {
            Answer::Yes
        } else {
            Answer::No
        })
    }
}

/// An endpoint on this host only. With a relay and address lookup, the key alone is enough to dial.
async fn endpoint() -> Result<Endpoint, Box<dyn Error>> {
    let builder = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports();
    Ok(builder.bind_addr((Ipv4Addr::LOCALHOST, 0))?.bind().await?)
}

#[tokio::main]
#[expect(clippy::print_stdout, reason = "the example shows what it does")]
async fn main() -> Result<(), Box<dyn Error>> {
    let server = endpoint().await?;
    let (link, listener) = Acceptor::new(server.clone(), ALPN, SecretGate).start()?;
    let serving = tokio::spawn(greeter::serve(listener, Bounds::DEFAULT.streams_total_max()));

    let address = server
        .bound_sockets()
        .into_iter()
        .fold(EndpointAddr::new(server.id()), EndpointAddr::with_ip_addr);
    let caller = endpoint().await?;
    let stranger = Dialler::new(caller.clone(), ALPN)
        .first_message(b"a guess")
        .connect(address.clone())
        .await;
    println!(
        "with a wrong secret: {}",
        stranger.err().map_or("let in".to_owned(), |e| e.to_string())
    );

    let dialler = Dialler::new(caller.clone(), ALPN).first_message(SECRET);
    let client = GreeterClient::connect(dialler.opener(address)).await?;
    println!("with the secret: {}", client.greet("Ada".to_owned()).call().await?.text);

    link.stop().await;
    serving.abort();
    caller.close().await;
    server.close().await;
    Ok(())
}
