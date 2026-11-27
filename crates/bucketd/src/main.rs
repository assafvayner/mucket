use std::process::ExitCode;
use std::time::Duration;

use anyhow::Context as _;
use bucketd::{Config, Server};
use bucketd_store::Store;
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

const LOG_FORMAT: &str = "BUCKETD_LOG_FORMAT";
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
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    match format {
        LogFormat::Text => builder.init(),
        LogFormat::Json => builder.json().init(),
    }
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
