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
use tracing_subscriber::EnvFilter;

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
    init_tracing(loaded.config.log_format);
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

fn init_tracing(format: LogFormat) {
    let filter = log_filter(std::env::var(EnvFilter::DEFAULT_ENV).ok().as_deref());
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(std::io::stdout().is_terminal());
    match format {
        LogFormat::Text => builder.init(),
        LogFormat::Json => builder.json().init(),
    }
}

fn log_filter(rust_log: Option<&str>) -> EnvFilter {
    rust_log
        .filter(|v| !v.is_empty())
        .and_then(|v| EnvFilter::try_new(v).ok())
        .unwrap_or_else(|| EnvFilter::new(DEFAULT_LOG_FILTER))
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
    let data_dir = config.data_dir.clone();
    let shutdown = shutdown_signal()?;
    let server = Server::bind(config).await?;
    tracing::info!(
        addr = %server.local_addr(),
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
    use tracing::Level;
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::*;

    fn with_filter(rust_log: Option<&str>, check: impl FnOnce()) {
        let subscriber = tracing_subscriber::registry().with(log_filter(rust_log));
        tracing::subscriber::with_default(subscriber, check);
    }

    #[test]
    fn default_filter_is_info_for_mucket_and_silences_s3s() {
        with_filter(None, || {
            assert!(tracing::enabled!(target: "mucket::server", Level::INFO));
            assert!(tracing::enabled!(target: "mucket_s3::object_ops", Level::INFO));
            assert!(tracing::enabled!(target: "mucket_store::blob", Level::INFO));
            assert!(!tracing::enabled!(target: "mucket::server", Level::DEBUG));
            assert!(!tracing::enabled!(target: "s3s::service", Level::ERROR));
        });
    }

    #[test]
    fn rust_log_overrides_the_default_filter() {
        with_filter(Some("s3s=debug"), || {
            assert!(tracing::enabled!(target: "s3s::service", Level::DEBUG));
        });
        with_filter(Some(""), || {
            assert!(!tracing::enabled!(target: "s3s::service", Level::ERROR));
        });
    }
}
