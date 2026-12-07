use std::path::PathBuf;

use clap::builder::{OsStringValueParser, TypedValueParser as _};
use clap::{Args, Parser, Subcommand};
use serde::Serialize;

/// A single-node S3-compatible server for local development and testing.
///
/// Each setting is taken from its flag, else its environment variable, else its key in the
/// config file, else its default. An empty value counts as unset.
#[derive(Parser)]
#[command(name = "mucket", version, args_override_self = true)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Command>,
    #[command(flatten)]
    pub settings: SettingArgs,
}

#[derive(Subcommand)]
pub enum Command {
    /// Exit 0 if the server answers on its API address, else 1
    Healthcheck,
}

#[derive(Args, Clone, Debug, Default, Serialize)]
pub struct SettingArgs {
    /// TOML config file [env: MUCKET_CONFIG] [default: /etc/mucket/mucket.toml if it exists]
    #[arg(
        long,
        global = true,
        allow_hyphen_values = true,
        value_parser = OsStringValueParser::new().map(PathBuf::from)
    )]
    #[serde(skip)]
    pub config: Option<PathBuf>,
    /// Root user's access key [env: MUCKET_ROOT_ACCESS_KEY] [file: root_access_key] [required]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub root_access_key: Option<String>,
    /// Root user's secret key [env: MUCKET_ROOT_SECRET_KEY] [file: root_secret_key] [required]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub root_secret_key: Option<String>,
    /// Data directory [env: MUCKET_DATA_DIR] [file: data_dir] [default: /data]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub data_dir: Option<String>,
    /// Region [env: MUCKET_REGION] [file: region] [default: us-east-1]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub region: Option<String>,
    /// Base domain for virtual-host addressing [env: MUCKET_DOMAIN] [file: domain] [default: unset, path-style only]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub domain: Option<String>,
    /// S3 API listen address [env: MUCKET_API_ADDR] [file: api_addr] [default: 0.0.0.0:9000]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub api_addr: Option<String>,
    /// Website listen address [env: MUCKET_WEBSITE_ADDR] [file: website_addr] [default: 0.0.0.0:9001]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub website_addr: Option<String>,
    /// <bucket>.<website-domain> names a bucket on the website listener [env: MUCKET_WEBSITE_DOMAIN] [file: website_domain] [default: s3-website.localhost]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub website_domain: Option<String>,
    /// Fsync writes: true/false, on/off or 1/0 [env: MUCKET_FSYNC] [file: fsync] [default: true]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub fsync: Option<String>,
    /// Log format: text or json [env: MUCKET_LOG_FORMAT] [file: log_format] [default: text]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub log_format: Option<String>,
    /// SO_RCVBUF and SO_SNDBUF of connections in bytes, 0 for kernel autotuning [env: MUCKET_SOCKET_BUFFER] [file: socket_buffer] [default: 262144]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub socket_buffer: Option<String>,
    /// 12-digit account id in ARNs and owner ids [env: MUCKET_ACCOUNT_ID] [file: account_id] [default: 000000000000]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub account_id: Option<String>,
    /// Let aws:SecureTransport follow X-Forwarded-Proto [env: MUCKET_TRUST_FORWARDED_PROTO] [file: trust_forwarded_proto] [default: false]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub trust_forwarded_proto: Option<String>,
    /// Give new buckets every Block Public Access flag [env: MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK] [file: default_public_access_block] [default: true]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub default_public_access_block: Option<String>,
    /// Let RUST_LOG enable the s3s library's debug lines [env: MUCKET_LOG_S3S_DEBUG] [file: log_s3s_debug] [default: false]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub log_s3s_debug: Option<String>,
    /// TOML file of users, keys, roles, policies and buckets to create at startup [env: MUCKET_BOOTSTRAP] [file: bootstrap] [default: unset]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub bootstrap: Option<String>,
    /// Connections served at once on both listeners: auto or 1 to 65536 [env: MUCKET_MAX_CONNECTIONS] [file: max_connections] [default: auto]
    #[arg(long, global = true, allow_hyphen_values = true)]
    pub max_connections: Option<String>,
}
