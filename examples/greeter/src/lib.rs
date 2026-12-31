//! The greeter example: its service and its client, on any transport.
//!
//! [`serve`] answers the calls that come through a listener, [`GreeterClient::connect`] makes them through an opener.
//! Neither knows what carries the bytes.

use std::sync::LazyLock;

use greeter_api::{Greeter, GreetingOwned};
use wire_weaver::call::Error;
use wire_weaver::{CallContext, Peer, PeerKey};
use wire_weaver_client::in_process::TokioClock;
use wire_weaver_client::snapshots::Resolver;
use wire_weaver_client::{ClientConfig, Commander, StreamOpener, WwClient};
use wire_weaver_server::{Backend, Connection, Limits, Listener, Pumps, Server, Serves};

/// Serves the greeter on `listener` until the listener ends, at most `connections_max` WireWeaver connections at once.
///
/// # Errors
///
/// The listener's own error.
pub async fn serve<L: Listener>(listener: L, connections_max: usize) -> Result<(), L::Error> {
    let make = |connection: &Connection| Served {
        service: Hello,
        pumps: connection.pumps.clone(),
    };
    Server::new(TokioClock::new())
        .limits(Limits {
            connections_max,
            ..Limits::default()
        })
        .serve(link_config(), listener, make, std::future::pending::<()>())
        .await
}

fn link_config() -> ww_device::LinkConfig<'static> {
    ww_device::LinkConfig::new(
        greeter_api::GREETER_API_FULL_GID,
        greeter_api::GREETER_API_WIRE_VERSION,
        api_server::api_hash(),
        api_server::image_facts(),
        ww_client_server::COMPACT_VERSION,
    )
}

/// The service: it keeps no state.
struct Hello;

/// One connection's server.
struct Served {
    service: Hello,
    pumps: Pumps,
}

impl Serves for Served {
    type Service = Hello;
    type Pumps = Pumps;

    fn service(&self) -> &Hello {
        &self.service
    }

    fn pumps(&self) -> &Pumps {
        &self.pumps
    }
}

impl Backend for Served {}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the API is async, and these two answers wait for nothing"
)]
impl Greeter for Hello {
    async fn greet(&self, _: &CallContext, name: String) -> Result<GreetingOwned, Error> {
        Ok(GreetingOwned {
            text: format!("Hello, {name}!"),
        })
    }

    async fn caller(&self, cx: &CallContext) -> Result<[u8; 32], Error> {
        Ok(match cx.peer {
            Peer::Key(PeerKey(key)) => key,
            _ => [0; 32],
        })
    }
}

mod api_server {
    wire_weaver::ww_codegen!(
        greeter_api :: GreeterApi for super::Served,
        server = true,
        serve_trait = "greeter_api::Greeter",
    );
}

/// The greeter's client.
pub struct GreeterClient {
    cmd: Commander,
}

impl WwClient for GreeterClient {
    fn default_config() -> ClientConfig {
        ClientConfig::default()
    }

    fn try_from_cmd(cmd: Commander) -> Result<Self, wire_weaver_client::Error> {
        Ok(Self { cmd })
    }
}

static RESOLVER: LazyLock<Resolver> = LazyLock::new(Resolver::new);

impl GreeterClient {
    /// A client on a stream of `opener`.
    ///
    /// # Errors
    ///
    /// Why the stream did not open, or the server refused it.
    pub async fn connect(opener: StreamOpener) -> anyhow::Result<Self> {
        Self::config(|c| c.stream(opener.clone()).resolver(&RESOLVER))
            .connect()
            .await
    }
}

mod api_client {
    wire_weaver::ww_codegen!(greeter_api :: GreeterApi for super::GreeterClient, client = "std_client");
}
