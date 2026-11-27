use std::process::ExitCode;
use std::time::Duration;

use anyhow::Context as _;
use bucketd::{Config, Server};
use bucketd_store::Store;
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

const LOG_FORMAT: &str = "BUCKETD_LOG_FORMAT";
const DEFAULT_LOG_FILTER: &str = "warn,bucketd=info,bucketd_s3=info,bucketd_store=info,s3s=off";
const GC_INTERVAL: Duration = Duration::from_secs(3600);

enum LogFormat {
    Text,
    Json,
}

fn main() -> ExitCode {
    let format = match std::env::var(LOG_FORMAT).ok().as_deref() {
        None | Some("" | "text") => LogFormat::Text,
        Some("json") => LogFormat::Json,
        Some(other) => {
            eprintln!("bucketd: {LOG_FORMAT}={other:?} is invalid: expected text or json");
            return ExitCode::from(2);
        }
    };
    init_tracing(format);

    let config = match Config::from_env(|k| std::env::var(k).ok()) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("bucketd: {error}");
            return ExitCode::from(2);
        }
    };

    match run(config) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = format!("{error:#}"), "bucketd failed");
            eprintln!("bucketd: {error:#}");
            ExitCode::from(1)
        }
    }
}

fn init_tracing(format: LogFormat) {
    let filter = log_filter(std::env::var(EnvFilter::DEFAULT_ENV).ok().as_deref());
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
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
        "bucketd started"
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
    fn default_filter_is_info_for_bucketd_and_silences_s3s() {
        with_filter(None, || {
            assert!(tracing::enabled!(target: "bucketd::server", Level::INFO));
            assert!(tracing::enabled!(target: "bucketd_s3::object_ops", Level::INFO));
            assert!(tracing::enabled!(target: "bucketd_store::blob", Level::INFO));
            assert!(!tracing::enabled!(target: "bucketd::server", Level::DEBUG));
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
