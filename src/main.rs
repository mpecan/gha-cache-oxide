//! Binary entry point. Keep this thin — orchestration only, no logic. All
//! testable behaviour lives in `gha_cache_oxide::*`.

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use axum_server::tls_rustls::RustlsConfig;
use gha_cache_oxide::auth::{HttpJwksFetcher, JwksCache};
use gha_cache_oxide::config::{AppConfig, DbConfig, MysqlConfig, PostgresConfig, StorageConfig};
use gha_cache_oxide::db::id::now_ms;
use gha_cache_oxide::db::{Db, MysqlDb, PostgresDb, SqliteDb};
use gha_cache_oxide::state::AppState;
use gha_cache_oxide::storage::{
    FilesystemAdapter, GcsAdapter, GcsConfig, S3Adapter, S3Config, StorageAdapter,
};
use gha_cache_oxide::tasks::cleanup;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = AppConfig::from_env().context("loading configuration from environment")?;
    gha_cache_oxide::init_tracing(config.log_format).context("initialising tracing subscriber")?;

    // Debug-format the whole config — Secret fields redact themselves, so
    // this is safe. Drop to info so it surfaces at the default log level.
    tracing::info!(?config, "resolved configuration");

    // Read the TLS files before touching the database or binding a
    // port: a bad certificate or key fails startup, not a handshake.
    let tls = load_tls(&config)?;

    let db = connect_db(&config.database).await?;
    db.migrate().await.context("running database migrations")?;
    tracing::info!("database ready");

    gha_cache_oxide::run_startup_sweep(&*db, now_ms())
        .await
        .context("clearing stale merge claims on startup")?;

    let storage = connect_storage(&config.storage).await?;
    tracing::info!("storage ready");

    // Spawn the three background cleanup schedulers (issues #18, #73)
    // before the server starts accepting connections. `maybe_spawn`
    // consults `disable_cleanup_jobs` and logs the decision; the three
    // cadences (uploads/hourly/daily) match upstream cron and are shut
    // down via `cleanup_token` after axum drains.
    let cleanup_token = CancellationToken::new();
    let cleanup_schedulers = cleanup::maybe_spawn(
        cleanup::SchedulerSpawn {
            db: db.clone(),
            storage: storage.clone(),
            retention: cleanup::EntryRetention::from_config(&config),
            schedules: cleanup::CleanupSchedules {
                uploads: cleanup::Schedule::Cron(Box::new(config.cleanup_uploads_cron.clone())),
                hourly: cleanup::Schedule::Cron(Box::new(config.cleanup_hourly_cron.clone())),
                daily: cleanup::Schedule::Cron(Box::new(config.cleanup_daily_cron.clone())),
            },
        },
        config.disable_cleanup_jobs,
        cleanup_token.clone(),
    );

    // JWKS cache is lazy: first incoming request triggers the initial
    // fetch. Doing it here avoids blocking startup on an external host.
    let fetcher =
        HttpJwksFetcher::new(config.token.jwks_url.clone()).context("building JWKS client")?;
    let jwks = Arc::new(JwksCache::new(Arc::new(fetcher)));

    let protocol_addr = SocketAddr::from(([0, 0, 0, 0], config.port));
    let transfer_addr = config
        .transfer_port
        .map(|port| SocketAddr::from(([0, 0, 0, 0], port)));
    let state = AppState::new(db, storage, jwks, config);
    // Hold a tracker clone so we can drain in-flight merges after the
    // listeners stop; `state` itself is moved into the routers.
    let merge_tracker = state.merges.clone();
    let (protocol_app, transfer_app) = gha_cache_oxide::server::build_listener_apps(&state);
    let mut listeners = vec![bind("protocol", protocol_addr, protocol_app).await?];
    if let (Some(addr), Some(app)) = (transfer_addr, transfer_app) {
        listeners.push(bind("transfer", addr, app).await?);
    }
    // One shutdown signal drains every listener.
    gha_cache_oxide::server::serve(listeners, tls, shutdown_signal())
        .await
        .context("server terminated with an error")?;

    // Port of upstream's `nitro.hooks.hook('close', () =>
    // storage.waitForOngoingMerges())` in `plugins/setup.ts`.
    // Finish any lazy-merge tasks that were still streaming to the
    // merged blob when the shutdown signal arrived; the CLI only
    // exits once this is done so a SIGTERM mid-download still lands
    // the merged blob.
    tracing::info!("awaiting in-flight lazy merges");
    merge_tracker.shutdown().await;

    // Stop the cleanup schedulers. Cancellation lets each loop break
    // at its next `tokio::select!` poll; in-flight cycles finish first
    // so we don't leave a half-completed cleanup pass behind.
    // `Schedulers::shutdown` joins all three handles and warn-logs any
    // join error itself.
    if let Some(schedulers) = cleanup_schedulers {
        cleanup_token.cancel();
        schedulers.shutdown().await;
    }

    tracing::info!("shutdown complete");
    Ok(())
}

async fn bind(
    name: &'static str,
    addr: SocketAddr,
    app: axum::Router,
) -> anyhow::Result<gha_cache_oxide::server::Listener> {
    let tcp = TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding {name} listener on {addr}"))?;
    Ok(gha_cache_oxide::server::Listener { name, tcp, app })
}

/// Completes when the process receives a shutdown signal: `SIGINT`
/// (Ctrl-C) on every platform, plus `SIGTERM` on Unix. Either closes
/// every listener to new connections; `server::serve` returns once the
/// in-flight requests drain.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            s.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => tracing::info!("SIGINT received, shutting down"),
        () = terminate => tracing::info!("SIGTERM received, shutting down"),
    }
}

/// Loads the TLS pair, if TLS is on, and starts rereading it every
/// `TLS_RELOAD_SECONDS` so a certificate renewed in place is served to
/// new connections without a restart. The reload task runs until the
/// process exits.
fn load_tls(config: &AppConfig) -> anyhow::Result<Option<RustlsConfig>> {
    let Some(files) = &config.tls else {
        return Ok(None);
    };
    let tls =
        gha_cache_oxide::server::tls::load(files).context("loading TLS certificate and key")?;
    if let Some(every) = files.reload_every {
        tracing::info!(every_secs = every.as_secs(), "TLS certificate reload on");
        drop(gha_cache_oxide::server::tls::spawn_reloader(
            tls.clone(),
            files.clone(),
            every,
        ));
    }
    Ok(Some(tls))
}

/// Creates a `Db` handle for the configured driver. `SQLite`,
/// `Postgres`, and `MySQL` are all wired up.
async fn connect_db(cfg: &DbConfig) -> anyhow::Result<Arc<dyn Db>> {
    match cfg {
        DbConfig::Sqlite { path } => {
            let db = SqliteDb::connect(path)
                .await
                .with_context(|| format!("opening sqlite database at {}", path.display()))?;
            Ok(Arc::new(db))
        }
        DbConfig::Postgres(pg) => {
            let url = postgres_url(pg);
            let db = PostgresDb::connect(&url)
                .await
                .context("connecting to postgres database")?;
            Ok(Arc::new(db))
        }
        DbConfig::Mysql(my) => {
            let url = mysql_url(my);
            let db = MysqlDb::connect(&url)
                .await
                .context("connecting to mysql database")?;
            Ok(Arc::new(db))
        }
    }
}

/// Builds a libpq-style URL from the two-form Postgres config.
/// [`PostgresConfig::Url`] is used verbatim (operators typically carry
/// their own query parameters — `sslmode`, `connect_timeout`, etc.).
/// [`PostgresConfig::Parts`] is assembled into `postgres://user:pw@host:port/db`.
fn postgres_url(cfg: &PostgresConfig) -> String {
    match cfg {
        PostgresConfig::Url(url) => url.expose().to_string(),
        PostgresConfig::Parts {
            host,
            port,
            user,
            password,
            database,
        } => {
            // Percent-encode the password so special characters (`@`, `/`,
            // `:`, `?`, `#`) don't rewrite the URL authority. The other
            // fields are trusted to contain URL-safe characters (host,
            // user, database normally come from config / compose files).
            // `NON_ALPHANUMERIC` is a conservative set — matches what
            // `std::process::Command` escaping reviewers expect to see.
            use url::form_urlencoded::byte_serialize;
            let pw: String = byte_serialize(password.expose().as_bytes()).collect();
            format!("postgres://{user}:{pw}@{host}:{port}/{database}")
        }
    }
}

/// Builds a `mysql://` URL from the two-form `MySQL` config — same shape
/// as [`postgres_url`] with the protocol swapped. Operators using
/// [`MysqlConfig::Url`] pass theirs verbatim so they can carry options
/// (e.g. `?ssl-mode=REQUIRED`); the parts form percent-encodes the
/// password to keep special characters from rewriting the URL.
fn mysql_url(cfg: &MysqlConfig) -> String {
    match cfg {
        MysqlConfig::Url(url) => url.expose().to_string(),
        MysqlConfig::Parts {
            host,
            port,
            user,
            password,
            database,
        } => {
            use url::form_urlencoded::byte_serialize;
            let pw: String = byte_serialize(password.expose().as_bytes()).collect();
            format!("mysql://{user}:{pw}@{host}:{port}/{database}")
        }
    }
}

/// Builds a storage adapter for the configured driver. Filesystem, S3,
/// and GCS are all wired up.
async fn connect_storage(cfg: &StorageConfig) -> anyhow::Result<Arc<dyn StorageAdapter>> {
    match cfg {
        StorageConfig::Filesystem { path } => {
            let adapter = FilesystemAdapter::new(path).with_context(|| {
                format!("initialising filesystem storage at {}", path.display())
            })?;
            Ok(Arc::new(adapter))
        }
        StorageConfig::S3 {
            bucket,
            region,
            endpoint_url,
            access_key_id,
            secret_access_key,
        } => {
            let adapter = S3Adapter::new(S3Config {
                bucket: bucket.clone(),
                region: region.clone(),
                endpoint_url: endpoint_url.clone(),
                access_key_id: access_key_id.clone(),
                secret_access_key: secret_access_key.clone(),
                // Production uses the upstream-compatible default —
                // explicit `None` here documents the choice.
                key_prefix: None,
            })
            .await
            .with_context(|| format!("initialising s3 storage for bucket {bucket:?}"))?;
            Ok(Arc::new(adapter))
        }
        StorageConfig::Gcs {
            bucket,
            service_account_key,
            endpoint,
        } => {
            let adapter = GcsAdapter::new(GcsConfig {
                bucket: bucket.clone(),
                service_account_key: service_account_key.clone(),
                endpoint: endpoint.clone(),
                // Production = upstream-compatible default; explicit
                // `None` documents the choice.
                key_prefix: None,
            })
            .await
            .with_context(|| format!("initialising gcs storage for bucket {bucket:?}"))?;
            Ok(Arc::new(adapter))
        }
    }
}
