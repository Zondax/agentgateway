//! Spike: embed agentgateway's HTTP/LLM data plane IN-PROCESS as an external
//! library consumer, running TWO independent proxies in one process, with the
//! `mcp` feature OFF and NO admin/metrics/readiness management ports.
//!
//! Run with:
//!   rustup run 1.95.0 cargo run -p agentgateway \
//!     --no-default-features --features tls-aws-lc --example embed_two
//!
//! This example deliberately uses ONLY the crate's `pub` API surface, to prove
//! that Kunobi can embed agentgateway via the public API.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use agent_core::drain::{self, DrainMode};
use agent_core::metrics as core_metrics;
use prometheus_client::registry::Registry;

use agentgateway::client::Client;
use agentgateway::llm::cost::ModelCatalog;
use agentgateway::proxy::Gateway;
use agentgateway::store::Stores;
use agentgateway::telemetry::metrics::Metrics;
use agentgateway::types::agent::{
	Bind, BindProtocol, Listener, ListenerName, ListenerProtocol, ListenerSet,
};
use agentgateway::{ProxyInputs, config};

const DATA_PLANE_PORTS: [&str; 2] = ["127.0.0.1:18081", "127.0.0.1:18082"];
// Ports the standalone binary normally opens for admin/metrics/readiness. We
// assert these are NEVER opened in the embedded, data-plane-only mode.
const MGMT_PORTS: [&str; 3] = ["127.0.0.1:15000", "127.0.0.1:15020", "127.0.0.1:15021"];

fn tcp_connectable(addr: &str) -> bool {
	let sa: SocketAddr = addr.parse().expect("valid socket addr");
	std::net::TcpStream::connect_timeout(&sa, Duration::from_millis(250)).is_ok()
}

/// Build a Bind that opens a plain-HTTP TCP listener on `addr`. A Bind plus one
/// Listener is enough to open the TCP port (no backend/route needed for the
/// listening proof).
fn http_bind(idx: usize, addr: SocketAddr) -> Bind {
	let bind_key = agent_core::strng::format!("embed-bind-{idx}");
	let listener_key = agent_core::strng::format!("embed-listener-{idx}");
	Bind {
		key: bind_key,
		address: addr,
		protocol: BindProtocol::http,
		tunnel_protocol: Default::default(),
		listeners: ListenerSet::from_list([Listener {
			key: listener_key,
			// `ListenerName: Default` is test-only (`#[cfg(test)]`), so an external
			// embedder must construct the name fields explicitly.
			name: ListenerName {
				gateway_name: agent_core::strng::literal!("embed"),
				gateway_namespace: agent_core::strng::literal!("default"),
				listener_name: agent_core::strng::EMPTY,
				listener_set: None,
			},
			hostname: Default::default(),
			protocol: ListenerProtocol::HTTP,
		}]),
	}
}

fn fail(msg: &str) -> ! {
	eprintln!("SPIKE FAIL: {msg}");
	std::process::exit(1);
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
	// Install a rustls crypto provider; the data plane's TLS machinery expects
	// one to be present. Ignore the error if one is already installed.
	let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

	// ---- 1. Shared infra, built once and shared across both proxies. ----
	let config = Arc::new(config::parse_config("{}".to_string(), None)?);

	// Metrics handle: build a registry, carve out a sub-registry, hand it to
	// the agentgateway Metrics constructor. The registry itself is discarded
	// (we open NO metrics server), proving metrics work in-process without a
	// scrape endpoint.
	let mut registry = Registry::default();
	let sub = core_metrics::sub_registry(&mut registry);
	let metrics = Arc::new(Metrics::new(sub, Default::default()));

	// Upstream client, mirroring src/app.rs (no connection pool / CA / xds).
	let client = Client::new(&config.dns, None, config.backend.clone(), Some(metrics.clone()));

	// Empty model catalog (we pass model_catalog explicitly into ProxyInputs).
	let model_catalog = ModelCatalog::empty();

	// One drain pair shared by both gateways drives graceful shutdown.
	let (drain_trigger, drain_watcher) = drain::new();

	// ---- 2 & 3. Spin up TWO independent data planes. ----
	for (idx, port) in DATA_PLANE_PORTS.iter().enumerate() {
		let addr: SocketAddr = port.parse().expect("valid data plane addr");

		// Each proxy gets its OWN Stores, so they are fully independent.
		let stores = Stores::new(config.ipv6_enabled, config.threading_mode);
		stores.binds.write().insert_bind(http_bind(idx, addr));

		let pi = Arc::new(ProxyInputs {
			cfg: config.clone(),
			stores,
			upstream: client.clone(),
			metrics: metrics.clone(),
			model_catalog: model_catalog.clone(),
			ca: None,
			// NOTE: with the `mcp` feature OFF there is NO `mcp_state` field.
		});

		let gw = Gateway::new(pi, drain_watcher.clone());
		tokio::spawn(gw.run());
	}

	// Give both gateways time to bind their TCP listeners.
	tokio::time::sleep(Duration::from_millis(750)).await;

	// ---- 4a. Both data planes must be LISTENING. ----
	for port in DATA_PLANE_PORTS {
		if tcp_connectable(port) {
			println!("OK   data plane listening: {port}");
		} else {
			fail(&format!("data plane {port} is NOT accepting connections"));
		}
	}

	// ---- 4b. NO management ports must be open. ----
	for port in MGMT_PORTS {
		if tcp_connectable(port) {
			fail(&format!(
				"management port {port} is OPEN but embedded mode must be data-plane-only"
			));
		} else {
			println!("OK   mgmt port refused (as expected): {port}");
		}
	}

	// ---- 5. Graceful shutdown via the drain trigger. ----
	// Drop our own watcher clone so the only remaining watchers are the ones
	// held inside the running gateways; start_drain_and_wait completes once
	// every watcher has been dropped (i.e. both gateways have drained).
	drop(drain_watcher);
	println!("...  draining both data planes");
	drain_trigger.start_drain_and_wait(DrainMode::Graceful).await;

	// After drain, both ports must STOP accepting within ~3s.
	let deadline = std::time::Instant::now() + Duration::from_secs(3);
	for port in DATA_PLANE_PORTS {
		loop {
			if !tcp_connectable(port) {
				println!("OK   data plane stopped: {port}");
				break;
			}
			if std::time::Instant::now() >= deadline {
				fail(&format!("data plane {port} still accepting after drain"));
			}
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
	}

	println!("SPIKE PASS: 2 in-process data planes, mgmt-port-free, stop-safe");
	Ok(())
}
