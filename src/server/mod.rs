//! Serving the app: one listener, or a protocol and a transfer
//! listener, plain HTTP or native TLS, with one graceful shutdown for
//! all of them.
//!
//! Built on `axum-server`: it serves an axum `Router` over plain TCP or
//! rustls with the same accept loop, handshakes TLS off that loop (with
//! a timeout, so a stalled client cannot hold the listener), and its
//! `Control` drains several servers at once, which is what one shutdown
//! signal across two listeners needs.

pub mod routers;
pub mod tls;

use std::future::Future;
use std::io;
use std::net::SocketAddr;

use axum::Router;
use axum_server::tls_rustls::RustlsConfig;
use axum_server::{Control, Handle};
use futures::future::try_join_all;

pub use routers::{build_protocol_app, build_transfer_app};

use crate::state::AppState;

/// A bound socket and the router it serves.
pub struct Listener {
    /// Names the listener in logs (`protocol`, `transfer`).
    pub name: &'static str,
    pub tcp: tokio::net::TcpListener,
    pub app: Router,
}

/// The routers for the configured listeners: `(protocol, transfer)`.
/// Without `TRANSFER_PORT` the one router serves every path and the
/// transfer router is `None`.
pub fn build_listener_apps(state: &AppState) -> (Router, Option<Router>) {
    if state.config.transfer_port.is_some() {
        (
            build_protocol_app(state.clone()),
            Some(build_transfer_app(state.clone())),
        )
    } else {
        (crate::build_app(state.clone()), None)
    }
}

/// Serves every listener until `shutdown` completes.
///
/// Then it stops accepting on all of them and waits for their in-flight requests to
/// finish, with no deadline (as `axum::serve`'s graceful shutdown).
/// `tls` applies to every listener.
///
/// # Errors
/// The first listener's I/O error; the others stop with it.
pub async fn serve(
    listeners: Vec<Listener>,
    tls: Option<RustlsConfig>,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    let control = Control::new();
    let servers = try_join_all(
        listeners
            .into_iter()
            .map(|l| serve_one(l, tls.clone(), Handle::with_control(control.clone()))),
    );
    tokio::pin!(servers);
    tokio::select! {
        result = &mut servers => result.map(drop),
        () = shutdown => {
            control.graceful_shutdown(None);
            servers.await.map(drop)
        }
    }
}

async fn serve_one(
    listener: Listener,
    tls: Option<RustlsConfig>,
    handle: Handle<SocketAddr>,
) -> io::Result<()> {
    let addr = listener.tcp.local_addr()?;
    let std_listener = listener.tcp.into_std()?;
    let service = listener.app.into_make_service();
    tracing::info!(
        listener = listener.name,
        %addr,
        tls = tls.is_some(),
        "gha-cache-oxide listening"
    );
    match tls {
        Some(config) => {
            axum_server::tls_rustls::from_tcp_rustls(std_listener, config)?
                .handle(handle)
                .serve(service)
                .await
        }
        None => {
            axum_server::from_tcp(std_listener)?
                .handle(handle)
                .serve(service)
                .await
        }
    }
}
