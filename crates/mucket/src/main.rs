use std::io::IsTerminal as _;
use std::path::Path;
use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use anyhow::Context as _;
use mucket::{
    Config, ConfigError, Loaded, LogFormat, Server, healthcheck, probe_addr, purge_expired_sessions,
};
use mucket_store::Store;
use tokio::signal::unix::{SignalKind, signal};
use tracing::{Level, Subscriber};
use tracing_subscriber::filter::{FilterExt as _, filter_fn};
use tracing_subscriber::layer::{Filter, Layer as _, SubscriberExt as _};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::{EnvFilter, fmt};

const DEFAULT_LOG_FILTER: &str = "warn,mucket=info,mucket_s3=info,mucket_store=info,s3s=off";
const GC_INTERVAL: Duration = Duration::from_secs(3600);
const HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(3);
const USAGE: &str = "usage: mucket [healthcheck]";

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    match (args.next(), args.next()) {
        (None, _) => serve_main(),
        (Some(command), None) if command == "healthcheck" => healthcheck_main(),
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

fn load_config() -> Result<Loaded, ConfigError> {
    Config::load(
        |k| std::env::var(k).ok(),
        |p| std::fs::read_to_string(p),
        Path::exists,
    )
}

fn serve_main() -> ExitCode {
    let loaded = match load_config() {
        Ok(loaded) => loaded,
        Err(error) => {
            eprintln!("mucket: {error}");
            return ExitCode::from(2);
        }
    };
    init_tracing(loaded.config.log_format, loaded.config.log_s3s_debug);
    loaded.sources.log();

    match run(loaded.config) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = format!("{error:#}"), "mucket failed");
            eprintln!("mucket: {error:#}");
            ExitCode::from(1)
        }
    }
}

fn healthcheck_main() -> ExitCode {
    match check_health() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("mucket healthcheck: {error:#}");
            ExitCode::from(1)
        }
    }
}

fn check_health() -> anyhow::Result<()> {
    let config = load_config()?.config;
    let addr = probe_addr(config.api_addr);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?
        .block_on(healthcheck(addr, HEALTHCHECK_TIMEOUT))?;
    Ok(())
}

/// `s3s_debug` lets s3s log below `info`: its debug lines print request and response details,
/// among them the expected signature of a request whose signature does not match.
fn init_tracing(format: LogFormat, s3s_debug: bool) {
    let filter = log_filter(
        std::env::var(EnvFilter::DEFAULT_ENV).ok().as_deref(),
        s3s_debug,
    );
    let layer = fmt::layer().with_ansi(std::io::stdout().is_terminal());
    match format {
        LogFormat::Text => tracing_subscriber::registry()
            .with(layer.with_filter(filter))
            .init(),
        LogFormat::Json => tracing_subscriber::registry()
            .with(layer.json().with_filter(filter))
            .init(),
    }
}

/// `RUST_LOG` (or the default), with every `s3s` target held at `info` or above unless
/// `s3s_debug` is set.
fn log_filter<S>(rust_log: Option<&str>, s3s_debug: bool) -> impl Filter<S> + use<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    let env = rust_log
        .filter(|v| !v.is_empty())
        .and_then(|v| EnvFilter::try_new(v).ok())
        .unwrap_or_else(|| EnvFilter::new(DEFAULT_LOG_FILTER));
    env.and(filter_fn(move |meta| {
        s3s_debug || !meta.target().starts_with("s3s") || *meta.level() <= Level::INFO
    }))
}

fn run(config: Config) -> anyhow::Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?
        .block_on(serve(config))
}

async fn serve(config: Config) -> anyhow::Result<()> {
    let region = config.region.clone();
    let website_domain = config.website_domain.clone();
    let data_dir = config.data_dir.clone();
    let shutdown = shutdown_signal()?;
    let server = Server::bind(config).await?;
    tracing::info!(
        addr = %server.local_addr(),
        website_addr = %server.website_local_addr(),
        website_domain,
        region,
        data_dir = %data_dir.display(),
        "mucket started"
    );

    let store = server.store();
    let gc = tokio::spawn(collect_garbage(store.clone()));
    server.serve(shutdown).await?;
    gc.abort();

    store.checkpoint().await.context("checkpointing WAL")?;
    tracing::info!("shutdown complete");
    Ok(())
}

fn shutdown_signal() -> anyhow::Result<impl Future<Output = ()> + Send + 'static> {
    let mut term = signal(SignalKind::terminate()).context("installing SIGTERM handler")?;
    let mut int = signal(SignalKind::interrupt()).context("installing SIGINT handler")?;
    Ok(async move {
        let name = tokio::select! {
            _ = term.recv() => "SIGTERM",
            _ = int.recv() => "SIGINT",
        };
        tracing::info!(signal = name, "shutting down");
    })
}

async fn collect_garbage(store: Store) {
    let mut interval = tokio::time::interval(GC_INTERVAL);
    loop {
        interval.tick().await;
        match store.gc().await {
            Ok(report) => tracing::info!(
                tmp_removed = report.tmp_removed,
                blobs_removed = report.blobs_removed,
                "garbage collection finished"
            ),
            Err(error) => tracing::error!(%error, "garbage collection failed"),
        }
        match purge_expired_sessions(&store, SystemTime::now()).await {
            Ok(purged) => tracing::info!(purged, "expired sessions purge finished"),
            Err(error) => tracing::error!(%error, "purging expired sessions failed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_filter(rust_log: Option<&str>, check: impl FnOnce()) {
        with_filters(rust_log, false, check);
    }

    fn with_filters(rust_log: Option<&str>, s3s_debug: bool, check: impl FnOnce()) {
        let subscriber = tracing_subscriber::registry().with(
            fmt::layer()
                .with_writer(std::io::sink)
                .with_filter(log_filter(rust_log, s3s_debug)),
        );
        tracing::subscriber::with_default(subscriber, check);
    }

    /// One test: callsite interest is cached process-wide, so `enabled!` checks under scoped
    /// subscribers that run on parallel test threads can see each other's filters.
    #[test]
    fn log_filter_rules() {
        with_filter(None, || {
            assert!(tracing::enabled!(target: "mucket::server", Level::INFO));
            assert!(tracing::enabled!(target: "mucket_s3::object_ops", Level::INFO));
            assert!(tracing::enabled!(target: "mucket_store::blob", Level::INFO));
            assert!(!tracing::enabled!(target: "mucket::server", Level::DEBUG));
            assert!(!tracing::enabled!(target: "s3s::service", Level::ERROR));
        });
        with_filter(Some("s3s=info"), || {
            assert!(tracing::enabled!(target: "s3s::service", Level::INFO));
        });
        with_filter(Some(""), || {
            assert!(!tracing::enabled!(target: "s3s::service", Level::ERROR));
        });
        for rust_log in [
            "trace",
            "s3s=debug",
            "s3s::service=trace",
            "s3s_sigv4=trace",
        ] {
            with_filter(Some(rust_log), || {
                assert!(
                    !tracing::enabled!(target: "s3s::service", Level::DEBUG),
                    "{rust_log}"
                );
                assert!(!tracing::enabled!(target: "s3s::ops::signature", Level::DEBUG));
                assert!(!tracing::enabled!(target: "s3s_sigv4", Level::TRACE));
            });
        }
        with_filter(Some("trace"), || {
            assert!(tracing::enabled!(target: "s3s::service", Level::INFO));
            assert!(tracing::enabled!(target: "mucket::server", Level::TRACE));
        });
        with_filters(Some("trace"), true, || {
            assert!(tracing::enabled!(target: "s3s::service", Level::DEBUG));
            assert!(tracing::enabled!(target: "s3s_sigv4", Level::TRACE));
        });
    }
}
