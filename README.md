# ww_iroh

[![CI](https://github.com/romixlab/ww_iroh/actions/workflows/ci.yml/badge.svg)](https://github.com/romixlab/ww_iroh/actions/workflows/ci.yml)
[![spirit_level](.github/spl-badge.svg)](https://spl.vhrd.tech/tiers/small-workspace/)

[WireWeaver](https://github.com/vhrdtech/wire_weaver) APIs over [iroh](https://github.com/n0-computer/iroh). A program serves its API to others and knows each by its public key. They connect directly or through a relay. The data is encrypted between the two ends.

The crate adds what a server needs in front of iroh: a gate that decides who is let in, and bounds on what each peer may take.

```rust
struct SecretGate;

impl Gate for SecretGate {
    async fn by_key(&self, _key: &PeerKey) -> Result<KeyAnswer, GateError> {
        Ok(KeyAnswer::AskMessage)
    }
    async fn by_message(&self, _key: &PeerKey, message: &[u8]) -> Result<Answer, GateError> {
        Ok(if same_secret(message, SECRET) { Answer::Yes } else { Answer::No })
    }
}

// one side serves its API on an iroh endpoint
let (link, listener) = Acceptor::new(server, b"greeter/1", SecretGate).start()?;
tokio::spawn(greeter::serve(listener, Bounds::DEFAULT.streams_total_max()));

// the other one calls it
let dialler = Dialler::new(caller, b"greeter/1").first_message(SECRET);
let client = GreeterClient::connect(dialler.opener(address)).await?;
println!("{}", client.greet("Ada".to_owned()).call().await?.text);
```

The whole program is [`greet.rs`](crates/ww_iroh/examples/greet.rs). Run it with `cargo run --example greet`.

## What it does

- The gate decides by the peer's key, by a first message such as a secret, or by both. A peer reaches nothing of the API before the gate's yes.
- A gate that fails, panics, or does not answer in time refuses. Every refusal looks the same to the peer.
- Connections, unproven connections, streams, message size, and idle time have limits. Each limit is a setting with a default.
- The program can end a guest at once, together with its streams.
- The dialling side builds for `wasm32-unknown-unknown` with `default-features = false`. A WireWeaver client takes its openers there too. No test runs in a real browser yet, see `WEB-3` in [FEATURES.md](FEATURES.md).

The documentation of the crate describes the limits and what a flood of connections can still do.

## Using it

```toml
[dependencies]
ww_iroh = { git = "https://github.com/romixlab/ww_iroh" }
```

The licence is in [LICENSE](LICENSE).
