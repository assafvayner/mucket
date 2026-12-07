use std::io::IsTerminal as _;
use std::net::SocketAddr;
use std::path::Path;
use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use anyhow::Context as _;
use clap::Parser as _;
use mucket::bootstrap::{self, BootstrapError, Settings};
use mucket::cli::{Cli, Command, SettingArgs};
use mucket::{
    Config, ConfigError, LogFormat, Server, healthcheck, probe_addr, purge_aborted_uploads,
    purge_expired_sessions, resolve_api_addr, server_settings,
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

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        None => serve_main(&cli.settings),
        Some(Command::Healthcheck) => healthcheck_main(&cli.settings),
    }
}

fn serve_main(args: &SettingArgs) -> ExitCode {
    let loaded = match Config::load(
        args,
        |k| std::env::var(k).ok(),
        |p| std::fs::read_to_string(p),
        Path::exists,
    ) {
        Ok(loaded) => loaded,
        Err(error) => {
            eprintln!("mucket: {error}");
            return ExitCode::from(2);
        }
    };
    init_tracing(loaded.config.log_format, loaded.config.log_s3s_debug);
    loaded.log();

    let bootstrap_setting = loaded.spelling("bootstrap");
    match run(loaded.config, bootstrap_setting) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = format!("{error:#}"), "mucket failed");
            eprintln!("mucket: {error:#}");
            ExitCode::from(exit_code(&error))
        }
    }
}

/// 2 for a bootstrap file that cannot be read, parsed or validated (invalid configuration), else 1.
fn exit_code(error: &anyhow::Error) -> u8 {
    let invalid_file = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<BootstrapError>())
        .is_some_and(BootstrapError::is_invalid_file);
    if invalid_file { 2 } else { 1 }
}

fn healthcheck_main(args: &SettingArgs) -> ExitCode {
    let addr = match healthcheck_addr(args) {
        Ok(addr) => addr,
        Err(error) => {
            eprintln!("mucket healthcheck: {error}");
            return ExitCode::from(2);
        }
    };
    match check_health(probe_addr(addr)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("mucket healthcheck: {error:#}");
            ExitCode::from(1)
        }
    }
}

fn healthcheck_addr(args: &SettingArgs) -> Result<SocketAddr, ConfigError> {
    let mut args = unset_when_empty(args.clone());
    if args.api_addr.is_none()
        && let Some(server) = server_settings(Path::new("/proc"), std::process::id())
    {
        args.api_addr = server.api_addr;
        if args.config.is_none() {
            args.config = server.config;
        }
    }
    resolve_api_addr(
        &args,
        |k| std::env::var(k).ok(),
        |p| std::fs::read_to_string(p),
        Path::exists,
    )
}

fn unset_when_empty(mut args: SettingArgs) -> SettingArgs {
    args.api_addr = args.api_addr.filter(|v| !v.is_empty());
    args.config = args.config.filter(|v| !v.as_os_str().is_empty());
    args
}

fn check_health(addr: SocketAddr) -> anyhow::Result<()> {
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

fn run(config: Config, bootstrap_setting: String) -> anyhow::Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?
        .block_on(serve(config, bootstrap_setting))
}

async fn serve(config: Config, bootstrap_setting: String) -> anyhow::Result<()> {
    let region = config.region.clone();
    let website_domain = config.website_domain.clone();
    let data_dir = config.data_dir.clone();
    let bootstrap_file = config.bootstrap.clone();
    let account_id = config.account_id.clone();
    let root_access_key = config.root_access_key.clone();
    let default_public_access_block = config.default_public_access_block;
    let shutdown = shutdown_signal()?;
    let server = Server::bind(config).await?;
    if let Some(path) = &bootstrap_file {
        let settings = Settings {
            account_id: &account_id,
            root_access_key: &root_access_key,
            default_public_access_block,
        };
        bootstrap::run(&server.store(), path, &settings)
            .await
            .with_context(|| format!("{bootstrap_setting} (bootstrap)"))?;
    }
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
        match purge_aborted_uploads(&store, SystemTime::now()).await {
            Ok(purged) => tracing::info!(purged, "aborted upload tombstones purge finished"),
            Err(error) => tracing::error!(%error, "purging aborted upload tombstones failed"),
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
    fn exit_codes() {
        let path = || std::path::PathBuf::from("/etc/mucket/bootstrap.toml");
        let errors = [
            BootstrapError::Read {
                path: path(),
                source: std::io::Error::from(std::io::ErrorKind::NotFound),
            },
            BootstrapError::TooLarge { path: path() },
            BootstrapError::Parse {
                path: path(),
                message: "line 1, column 1: x".to_owned(),
            },
            BootstrapError::Invalid {
                path: path(),
                entry: r#"user "app""#.to_owned(),
                message: "invalid name".to_owned(),
            },
            BootstrapError::Store {
                path: path(),
                entry: r#"user "app""#.to_owned(),
                source: mucket_store::StoreError::EntityAlreadyExists,
            },
            BootstrapError::Credentials(mucket_iam::credentials::CredentialError),
        ];
        let codes: Vec<u8> = errors
            .into_iter()
            .map(|e| exit_code(&anyhow::Error::new(e).context("MUCKET_BOOTSTRAP (bootstrap)")))
            .collect();
        assert_eq!(codes, [2, 2, 2, 2, 1, 1]);
        let server = mucket::ServerError::Store(mucket_store::StoreError::Locked);
        assert_eq!(exit_code(&anyhow::Error::new(server)), 1);
    }

    #[test]
    fn empty_own_healthcheck_flags_count_as_unset() {
        let cli =
            Cli::try_parse_from(["mucket", "healthcheck", "--api-addr=", "--config="]).unwrap();
        let args = unset_when_empty(cli.settings);
        assert!(args.api_addr.is_none());
        assert!(args.config.is_none());
    }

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
