use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use figment::value::{Dict, Map, Value};
use figment::{Figment, Metadata, Profile, Provider};
use s3s::host::SingleDomain;
use s3s::region::Region;

use crate::cli::SettingArgs;

const CONFIG_VAR: &str = "MUCKET_CONFIG";
const DEFAULT_CONFIG_PATH: &str = "/etc/mucket/mucket.toml";

const DEFAULT_DATA_DIR: &str = "/data";
const DEFAULT_REGION: &str = "us-east-1";
const DEFAULT_API_ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 9000);
const DEFAULT_WEBSITE_ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 9001);
const DEFAULT_WEBSITE_DOMAIN: &str = "s3-website.localhost";
const DEFAULT_ACCOUNT_ID: &str = "000000000000";
const DEFAULT_SOCKET_BUFFER: u32 = 256 * 1024;
/// Below this the kernel's clamp leaves a buffer smaller than one loopback segment (64 KiB MSS).
const MIN_SOCKET_BUFFER: u32 = 64 * 1024;
const MAX_SOCKET_BUFFER: u32 = i32::MAX as u32;
const MAX_MAX_CONNECTIONS: u32 = 65_536;

/// Every setting's key, in the order the startup log reports them.
const KEYS: [&str; 17] = [
    "root_access_key",
    "root_secret_key",
    "data_dir",
    "region",
    "domain",
    "api_addr",
    "website_addr",
    "website_domain",
    "fsync",
    "log_format",
    "socket_buffer",
    "account_id",
    "trust_forwarded_proto",
    "default_public_access_block",
    "log_s3s_debug",
    "bootstrap",
    "max_connections",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
}

/// How many connections are served at once on both listeners together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaxConnections {
    /// Derived at startup from the container's memory limit and the applied receive buffer.
    Auto,
    Fixed(u32),
}

#[derive(Clone, Debug)]
pub struct Config {
    pub root_access_key: String,
    pub root_secret_key: String,
    pub data_dir: PathBuf,
    pub region: String,
    pub domain: Option<String>,
    pub api_addr: SocketAddr,
    /// The website listener: plain HTTP, anonymous `GET`, `HEAD` and CORS `OPTIONS`.
    pub website_addr: SocketAddr,
    /// `<bucket>.<website_domain>` names a bucket on the website listener; lowercase, no port.
    pub website_domain: String,
    pub fsync: bool,
    pub log_format: LogFormat,
    /// `SO_RCVBUF` and `SO_SNDBUF` of API and website connections in bytes; 0 leaves kernel
    /// autotuning on.
    pub socket_buffer: u32,
    pub account_id: String,
    /// Whether `aws:SecureTransport` follows `X-Forwarded-Proto`.
    pub trust_forwarded_proto: bool,
    /// Whether new buckets get every Block Public Access flag.
    pub default_public_access_block: bool,
    /// Whether the `s3s` log targets may log below `info`.
    pub log_s3s_debug: bool,
    /// The bootstrap file applied before serving; `Config::load` does not open it.
    pub bootstrap: Option<PathBuf>,
    pub max_connections: MaxConnections,
}

/// Where a setting's value came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Flag,
    Env,
    File,
    Default,
}

impl Source {
    const ALL: [Source; 4] = [Source::Flag, Source::Env, Source::File, Source::Default];

    pub fn as_str(self) -> &'static str {
        match self {
            Source::Flag => "flag",
            Source::Env => "env",
            Source::File => "file",
            Source::Default => "default",
        }
    }
}

/// A flag that replaced a different, non-empty environment value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Override {
    pub key: &'static str,
    pub flag: String,
    pub env: String,
}

const UNSET: &str = "unset";

#[derive(Debug)]
pub struct Loaded {
    pub config: Config,
    /// The config file that was read, if any.
    pub file: Option<PathBuf>,
    pub sources: Vec<(&'static str, Source)>,
    pub overrides: Vec<Override>,
}

impl Loaded {
    /// `key` spelled as the layer it came from does: flag, environment variable or file key.
    pub fn spelling(&self, key: &str) -> String {
        let source = self
            .sources
            .iter()
            .find(|(k, _)| *k == key)
            .map_or(Source::Default, |(_, source)| *source);
        spell(key, source, self.file.as_deref())
    }

    pub fn log(&self) {
        let c = &self.config;
        let shown = |key: &str, value: &dyn fmt::Display| {
            let source = self
                .sources
                .iter()
                .find(|(k, _)| *k == key)
                .map_or(Source::Default, |(_, source)| *source);
            format!("{value} ({})", source.as_str())
        };
        let log_format = match c.log_format {
            LogFormat::Text => "text",
            LogFormat::Json => "json",
        };
        let max_connections = match c.max_connections {
            MaxConnections::Auto => "auto".to_owned(),
            MaxConnections::Fixed(max) => max.to_string(),
        };
        let bootstrap = c.bootstrap.as_ref().map(|p| p.display());
        tracing::info!(
            config_file = self.file.as_ref().map(|p| p.display().to_string()),
            root_access_key = shown("root_access_key", &c.root_access_key),
            root_secret_key = shown("root_secret_key", &c.root_secret_key),
            data_dir = shown("data_dir", &c.data_dir.display()),
            region = shown("region", &c.region),
            domain = shown("domain", &c.domain.as_deref().unwrap_or(UNSET)),
            api_addr = shown("api_addr", &c.api_addr),
            website_addr = shown("website_addr", &c.website_addr),
            website_domain = shown("website_domain", &c.website_domain),
            fsync = shown("fsync", &c.fsync),
            log_format = shown("log_format", &log_format),
            socket_buffer = shown("socket_buffer", &c.socket_buffer),
            account_id = shown("account_id", &c.account_id),
            trust_forwarded_proto = shown("trust_forwarded_proto", &c.trust_forwarded_proto),
            default_public_access_block = shown(
                "default_public_access_block",
                &c.default_public_access_block
            ),
            log_s3s_debug = shown("log_s3s_debug", &c.log_s3s_debug),
            bootstrap = match &bootstrap {
                Some(path) => shown("bootstrap", path),
                None => shown("bootstrap", &UNSET),
            },
            max_connections = shown("max_connections", &max_connections),
            "configuration loaded"
        );
        for o in &self.overrides {
            tracing::warn!(
                setting = o.key,
                flag = o.flag,
                env = o.env,
                "flag overrides a different environment value"
            );
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error(
        "{key} must be set: pass {}, set {} or put {key} in the config file",
        flag_name(key),
        env_name(key)
    )]
    Missing { key: &'static str },
    #[error("{setting} is {value}: expected {expected}")]
    Invalid {
        setting: String,
        value: String,
        expected: &'static str,
    },
    #[error("reading config file {}: {source}", path.display())]
    ReadFile { path: PathBuf, source: io::Error },
    #[error("config file {}: {message}", path.display())]
    Parse { path: PathBuf, message: String },
    #[error("config file {}: unknown key {key}", path.display())]
    UnknownKey { path: PathBuf, key: String },
    #[error(
        "api_addr (--api-addr, MUCKET_API_ADDR) and website_addr (--website-addr, \
         MUCKET_WEBSITE_ADDR) are both {addr}: the two listeners need different addresses"
    )]
    SameAddress { addr: SocketAddr },
}

impl Config {
    /// Resolves every setting from its flag, else the environment, else the config file, else
    /// the built-in default.
    pub fn load(
        args: &SettingArgs,
        env: impl Fn(&str) -> Option<String>,
        read_file: impl Fn(&Path) -> io::Result<String>,
        default_path_exists: impl Fn(&Path) -> bool,
    ) -> Result<Loaded, ConfigError> {
        let layers = Layers::read(args, &env, &read_file, &default_path_exists)?;

        let root_access_key = layers.get(&ROOT_ACCESS_KEY)?;
        let root_secret_key = layers.get(&ROOT_SECRET_KEY)?;
        let data_dir = layers.require(&DATA_DIR)?;
        let region = layers.require(&REGION)?;
        let domain = layers.get(&DOMAIN)?;
        let api_addr = layers.require(&API_ADDR)?;
        let website_addr = layers.require(&WEBSITE_ADDR)?;
        if api_addr == website_addr && api_addr.port() != 0 {
            return Err(ConfigError::SameAddress { addr: api_addr });
        }
        let website_domain = layers.require(&WEBSITE_DOMAIN)?;
        let fsync = layers.require(&FSYNC)?;
        let log_format = layers.require(&LOG_FORMAT)?;
        let socket_buffer = layers.require(&SOCKET_BUFFER)?;
        let account_id = layers.require(&ACCOUNT_ID)?;
        let trust_forwarded_proto = layers.require(&TRUST_FORWARDED_PROTO)?;
        let default_public_access_block = layers.require(&DEFAULT_PUBLIC_ACCESS_BLOCK)?;
        let log_s3s_debug = layers.require(&LOG_S3S_DEBUG)?;
        let bootstrap = layers.get(&BOOTSTRAP)?;
        let max_connections = layers.require(&MAX_CONNECTIONS)?;
        let config = Config {
            root_access_key: root_access_key.ok_or_else(|| ROOT_ACCESS_KEY.missing())?,
            root_secret_key: root_secret_key.ok_or_else(|| ROOT_SECRET_KEY.missing())?,
            data_dir,
            region,
            domain,
            api_addr,
            website_addr,
            website_domain,
            fsync,
            log_format,
            socket_buffer,
            account_id,
            trust_forwarded_proto,
            default_public_access_block,
            log_s3s_debug,
            bootstrap,
            max_connections,
        };

        Ok(Loaded {
            config,
            sources: KEYS.iter().map(|key| (*key, layers.source(key))).collect(),
            overrides: layers.overrides(),
            file: layers.path,
        })
    }
}

/// Resolves only `api_addr`, through the same layers as [`Config::load`]; other settings are
/// neither required nor validated.
pub fn resolve_api_addr(
    args: &SettingArgs,
    env: impl Fn(&str) -> Option<String>,
    read_file: impl Fn(&Path) -> io::Result<String>,
    default_path_exists: impl Fn(&Path) -> bool,
) -> Result<SocketAddr, ConfigError> {
    Layers::read(args, &env, &read_file, &default_path_exists)?.require(&API_ADDR)
}

fn spell(key: &str, source: Source, file: Option<&Path>) -> String {
    match (source, file) {
        (Source::Flag, _) => flag_name(key),
        (Source::Env, _) => env_name(key),
        (Source::File, Some(path)) => format!("{key} in {}", path.display()),
        (Source::File | Source::Default, _) => key.to_owned(),
    }
}

fn flag_name(key: &str) -> String {
    format!("--{}", key.replace('_', "-"))
}

fn env_name(key: &str) -> String {
    format!("MUCKET_{}", key.to_ascii_uppercase())
}

/// One layer's values, named after its [`Source`] so figment's metadata says where a merged
/// value came from.
struct Layer {
    source: Source,
    values: Dict,
}

impl Provider for Layer {
    fn metadata(&self) -> Metadata {
        Metadata::named(self.source.as_str())
    }

    fn data(&self) -> Result<Map<Profile, Dict>, figment::Error> {
        Ok(Profile::Default.collect(self.values.clone()))
    }
}

struct Layers {
    path: Option<PathBuf>,
    file: Layer,
    env: Layer,
    flags: Layer,
    merged: Figment,
}

impl Layers {
    fn read(
        args: &SettingArgs,
        env: &dyn Fn(&str) -> Option<String>,
        read_file: &dyn Fn(&Path) -> io::Result<String>,
        default_path_exists: &dyn Fn(&Path) -> bool,
    ) -> Result<Layers, ConfigError> {
        let env = |var: &str| env(var).filter(|v| !v.is_empty());
        let path = args
            .config
            .clone()
            .filter(|p| !p.as_os_str().is_empty())
            .or_else(|| env(CONFIG_VAR).map(PathBuf::from))
            .or_else(|| {
                let default = Path::new(DEFAULT_CONFIG_PATH);
                default_path_exists(default).then(|| default.to_path_buf())
            });
        let file_values = match &path {
            Some(path) => {
                let text = read_file(path).map_err(|source| ConfigError::ReadFile {
                    path: path.clone(),
                    source,
                })?;
                parse_file(path, &text)?
            }
            None => Dict::new(),
        };
        let file = Layer {
            source: Source::File,
            values: file_values,
        };
        let env = Layer {
            source: Source::Env,
            values: KEYS
                .iter()
                .filter_map(|key| Some(((*key).to_owned(), Value::from(env(&env_name(key))?))))
                .collect(),
        };
        let flags = Layer {
            source: Source::Flag,
            values: flag_values(args),
        };
        let merged = Figment::from(Layer {
            source: Source::Default,
            values: defaults(),
        })
        .merge(&file)
        .merge(&env)
        .merge(&flags);
        Ok(Layers {
            path,
            file,
            env,
            flags,
            merged,
        })
    }

    /// The merged value of `setting`, after checking its value in every layer, so a bad value
    /// is an error even where a higher layer overrides it.
    fn get<T>(&self, setting: &Setting<T>) -> Result<Option<T>, ConfigError> {
        for layer in [&self.file, &self.env, &self.flags] {
            if let Some(value) = layer.values.get(setting.key) {
                self.parse(setting, layer.source, value)?;
            }
        }
        match self.merged.find_value(setting.key) {
            Ok(value) => self
                .parse(setting, self.source(setting.key), &value)
                .map(Some),
            Err(_) => Ok(None),
        }
    }

    fn require<T>(&self, setting: &Setting<T>) -> Result<T, ConfigError> {
        self.get(setting)?.ok_or_else(|| setting.missing())
    }

    fn parse<T>(
        &self,
        setting: &Setting<T>,
        source: Source,
        value: &Value,
    ) -> Result<T, ConfigError> {
        raw(value)
            .and_then(setting.parse)
            .ok_or_else(|| ConfigError::Invalid {
                setting: self.spelling(setting.key, source),
                value: describe(value),
                expected: setting.expected,
            })
    }

    fn spelling(&self, key: &str, source: Source) -> String {
        spell(key, source, self.path.as_deref())
    }

    fn source(&self, key: &str) -> Source {
        self.merged
            .find_metadata(key)
            .and_then(|metadata| {
                Source::ALL
                    .into_iter()
                    .find(|s| s.as_str() == metadata.name)
            })
            .unwrap_or(Source::Default)
    }

    fn overrides(&self) -> Vec<Override> {
        KEYS.iter()
            .filter_map(|key| {
                let flag = self.flags.values.get(*key)?.as_str()?;
                let env = self.env.values.get(*key)?.as_str()?;
                (flag != env).then(|| Override {
                    key,
                    flag: flag.to_owned(),
                    env: env.to_owned(),
                })
            })
            .collect()
    }
}

fn flag_values(args: &SettingArgs) -> Dict {
    let Value::Dict(_, values) = Value::serialize(args).expect("SettingArgs serializes") else {
        unreachable!("SettingArgs serializes to a dict");
    };
    values
        .into_iter()
        .filter(|(_, value)| value.as_str().is_some_and(|v| !v.is_empty()))
        .collect()
}

fn defaults() -> Dict {
    [
        ("data_dir", Value::from(DEFAULT_DATA_DIR)),
        ("region", DEFAULT_REGION.into()),
        ("api_addr", DEFAULT_API_ADDR.to_string().into()),
        ("website_addr", DEFAULT_WEBSITE_ADDR.to_string().into()),
        ("website_domain", DEFAULT_WEBSITE_DOMAIN.into()),
        ("fsync", true.into()),
        ("log_format", "text".into()),
        ("socket_buffer", i64::from(DEFAULT_SOCKET_BUFFER).into()),
        ("account_id", DEFAULT_ACCOUNT_ID.into()),
        ("trust_forwarded_proto", false.into()),
        ("default_public_access_block", true.into()),
        ("log_s3s_debug", false.into()),
        ("max_connections", "auto".into()),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value))
    .collect()
}

fn parse_file(path: &Path, text: &str) -> Result<Dict, ConfigError> {
    let parse_error = |message: String| ConfigError::Parse {
        path: path.to_path_buf(),
        message,
    };
    let table: toml::Table = toml::from_str(text).map_err(|error| {
        let line = error
            .span()
            .map(|span| text[..span.start].matches('\n').count() + 1);
        parse_error(match line {
            Some(line) => format!("line {line}: {}", error.message()),
            None => error.message().to_owned(),
        })
    })?;
    if let Some(key) = table.keys().find(|key| !KEYS.contains(&key.as_str())) {
        return Err(ConfigError::UnknownKey {
            path: path.to_path_buf(),
            key: key.clone(),
        });
    }
    table
        .into_iter()
        .map(|(key, value)| {
            Value::serialize(value)
                .map(|value| (key, value))
                .map_err(|error| parse_error(error.to_string()))
        })
        .collect()
}

/// A raw setting value: flags and environment variables are strings, file values may also be
/// booleans or integers.
#[derive(Clone, Copy)]
enum Raw<'a> {
    Str(&'a str),
    Bool(bool),
    Int(i64),
}

fn raw(value: &Value) -> Option<Raw<'_>> {
    match value {
        Value::String(_, s) => Some(Raw::Str(s)),
        Value::Bool(_, b) => Some(Raw::Bool(*b)),
        Value::Num(_, n) => n
            .to_i128()
            .and_then(|i| i64::try_from(i).ok())
            .map(Raw::Int),
        _ => None,
    }
}

fn describe(value: &Value) -> String {
    match value {
        Value::String(_, s) => format!("{s:?}"),
        Value::Bool(_, b) => b.to_string(),
        Value::Num(_, n) => n
            .to_i128()
            .map_or_else(|| n.to_actual().to_string(), |i| i.to_string()),
        other => other.to_actual().to_string(),
    }
}

/// A setting's key, the form its value takes, and the parser that checks and converts it.
struct Setting<T> {
    key: &'static str,
    expected: &'static str,
    parse: fn(Raw<'_>) -> Option<T>,
}

impl<T> Setting<T> {
    fn missing(&self) -> ConfigError {
        ConfigError::Missing { key: self.key }
    }
}

const NON_EMPTY: &str = "a non-empty string";
const SOCKET_ADDR: &str = "an ip:port socket address";
const BOOLEAN: &str = "true, false, on, off, 1 or 0";

const ROOT_ACCESS_KEY: Setting<String> = Setting {
    key: "root_access_key",
    expected: NON_EMPTY,
    parse: non_empty,
};
const ROOT_SECRET_KEY: Setting<String> = Setting {
    key: "root_secret_key",
    expected: NON_EMPTY,
    parse: non_empty,
};
const DATA_DIR: Setting<PathBuf> = Setting {
    key: "data_dir",
    expected: NON_EMPTY,
    parse: |raw| non_empty(raw).map(PathBuf::from),
};
const REGION: Setting<String> = Setting {
    key: "region",
    expected: "a region name of lowercase letters, digits and hyphens",
    parse: region,
};
const DOMAIN: Setting<String> = Setting {
    key: "domain",
    expected: "a domain name",
    parse: domain,
};
const API_ADDR: Setting<SocketAddr> = Setting {
    key: "api_addr",
    expected: SOCKET_ADDR,
    parse: socket_addr,
};
const WEBSITE_ADDR: Setting<SocketAddr> = Setting {
    key: "website_addr",
    expected: SOCKET_ADDR,
    parse: socket_addr,
};
const WEBSITE_DOMAIN: Setting<String> = Setting {
    key: "website_domain",
    expected: "a domain name without a port",
    parse: website_domain,
};
const FSYNC: Setting<bool> = Setting {
    key: "fsync",
    expected: BOOLEAN,
    parse: boolean,
};
const LOG_FORMAT: Setting<LogFormat> = Setting {
    key: "log_format",
    expected: "text or json",
    parse: |raw| match raw {
        Raw::Str("text") => Some(LogFormat::Text),
        Raw::Str("json") => Some(LogFormat::Json),
        _ => None,
    },
};
const SOCKET_BUFFER: Setting<u32> = Setting {
    key: "socket_buffer",
    expected: "0 (kernel autotuning) or a whole number of bytes from 65536 to 2147483647",
    parse: socket_buffer,
};
const ACCOUNT_ID: Setting<String> = Setting {
    key: "account_id",
    expected: "a 12-digit account id",
    parse: account_id,
};
const TRUST_FORWARDED_PROTO: Setting<bool> = Setting {
    key: "trust_forwarded_proto",
    expected: BOOLEAN,
    parse: boolean,
};
const DEFAULT_PUBLIC_ACCESS_BLOCK: Setting<bool> = Setting {
    key: "default_public_access_block",
    expected: BOOLEAN,
    parse: boolean,
};
const LOG_S3S_DEBUG: Setting<bool> = Setting {
    key: "log_s3s_debug",
    expected: BOOLEAN,
    parse: boolean,
};
const BOOTSTRAP: Setting<PathBuf> = Setting {
    key: "bootstrap",
    expected: NON_EMPTY,
    parse: |raw| non_empty(raw).map(PathBuf::from),
};
const MAX_CONNECTIONS: Setting<MaxConnections> = Setting {
    key: "max_connections",
    expected: "auto or a whole number from 1 to 65536",
    parse: max_connections,
};

fn socket_addr(raw: Raw<'_>) -> Option<SocketAddr> {
    match raw {
        Raw::Str(s) => s.parse().ok(),
        Raw::Bool(_) | Raw::Int(_) => None,
    }
}

fn boolean(raw: Raw<'_>) -> Option<bool> {
    match raw {
        Raw::Str("true" | "on" | "1") | Raw::Bool(true) | Raw::Int(1) => Some(true),
        Raw::Str("false" | "off" | "0") | Raw::Bool(false) | Raw::Int(0) => Some(false),
        Raw::Str(_) | Raw::Int(_) => None,
    }
}

fn non_empty(raw: Raw<'_>) -> Option<String> {
    match raw {
        Raw::Str(s) if !s.is_empty() => Some(s.to_owned()),
        _ => None,
    }
}

fn region(raw: Raw<'_>) -> Option<String> {
    let s = non_empty(raw)?;
    s.parse::<Region>().ok()?;
    Some(s)
}

fn domain(raw: Raw<'_>) -> Option<String> {
    let s = non_empty(raw)?;
    SingleDomain::new(&s).ok()?;
    Some(s)
}

/// A `domain`-valid name without a port, lowercased: website hosts are matched against it after
/// `website_host` lowercases them.
fn website_domain(raw: Raw<'_>) -> Option<String> {
    let s = domain(raw)?;
    (!s.contains(':')).then(|| s.to_ascii_lowercase())
}

fn account_id(raw: Raw<'_>) -> Option<String> {
    match raw {
        Raw::Str(s) if s.len() == 12 && s.bytes().all(|b| b.is_ascii_digit()) => Some(s.to_owned()),
        _ => None,
    }
}

fn socket_buffer(raw: Raw<'_>) -> Option<u32> {
    let bytes = match raw {
        Raw::Str(s) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => s.parse().ok()?,
        Raw::Int(i) => u32::try_from(i).ok()?,
        _ => return None,
    };
    (bytes == 0 || (MIN_SOCKET_BUFFER..=MAX_SOCKET_BUFFER).contains(&bytes)).then_some(bytes)
}

fn max_connections(raw: Raw<'_>) -> Option<MaxConnections> {
    let max: u32 = match raw {
        Raw::Str("auto") => return Some(MaxConnections::Auto),
        Raw::Str(s) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => s.parse().ok()?,
        Raw::Int(i) => u32::try_from(i).ok()?,
        _ => return None,
    };
    (1..=MAX_MAX_CONNECTIONS)
        .contains(&max)
        .then_some(MaxConnections::Fixed(max))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use clap::{CommandFactory as _, Parser as _};
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;
    use crate::cli::{Cli, Command};

    const ROOT_KEYS: [(&str, &str); 2] = [
        ("MUCKET_ROOT_ACCESS_KEY", "ak"),
        ("MUCKET_ROOT_SECRET_KEY", "sk"),
    ];
    const FILE: &str = "/cfg/mucket.toml";
    const BOOLEANS: [&str; 4] = [
        "fsync",
        "trust_forwarded_proto",
        "default_public_access_block",
        "log_s3s_debug",
    ];

    fn map(entries: &[(&str, &str)]) -> HashMap<String, String> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn args(argv: &[&str]) -> SettingArgs {
        Cli::try_parse_from(std::iter::once("mucket").chain(argv.iter().copied()))
            .unwrap()
            .settings
    }

    /// Loads with `argv` as the command line, `env` as the environment and `files` as the only
    /// files on disk.
    fn load_from(
        argv: &[&str],
        env: &[(&str, &str)],
        files: &[(&str, &str)],
    ) -> Result<Loaded, ConfigError> {
        let env = map(env);
        let files = map(files);
        Config::load(
            &args(argv),
            |k| env.get(k).cloned(),
            |p| {
                files
                    .get(p.to_str().unwrap())
                    .cloned()
                    .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))
            },
            |p| files.contains_key(p.to_str().unwrap()),
        )
    }

    /// `flags` are `(flag without dashes, value)` pairs; `file` is read from `FILE` through
    /// `MUCKET_CONFIG`.
    fn load(
        flags: &[(&str, &str)],
        env: &[(&str, &str)],
        file: Option<&str>,
    ) -> Result<Loaded, ConfigError> {
        let argv: Vec<String> = flags
            .iter()
            .map(|(flag, value)| format!("--{flag}={value}"))
            .collect();
        let argv: Vec<&str> = argv.iter().map(String::as_str).collect();
        let mut env = env.to_vec();
        let mut files = Vec::new();
        if let Some(text) = file {
            env.push((CONFIG_VAR, FILE));
            files.push((FILE, text));
        }
        load_from(&argv, &env, &files)
    }

    fn with_file(env: &[(&str, &str)], toml: &str) -> Result<Loaded, ConfigError> {
        load(&[], env, Some(toml))
    }

    fn source(loaded: &Loaded, key: &str) -> Source {
        loaded
            .sources
            .iter()
            .find(|(k, _)| *k == key)
            .unwrap_or_else(|| panic!("no source for {key}"))
            .1
    }

    fn env_var(key: &str) -> String {
        format!("MUCKET_{}", key.to_ascii_uppercase())
    }

    fn flag(key: &str) -> String {
        key.replace('_', "-")
    }

    fn shown(c: &Config, key: &str) -> String {
        match key {
            "region" => c.region.clone(),
            "api_addr" => c.api_addr.to_string(),
            "fsync" => c.fsync.to_string(),
            "trust_forwarded_proto" => c.trust_forwarded_proto.to_string(),
            "default_public_access_block" => c.default_public_access_block.to_string(),
            "log_s3s_debug" => c.log_s3s_debug.to_string(),
            "socket_buffer" => c.socket_buffer.to_string(),
            "max_connections" => match c.max_connections {
                MaxConnections::Auto => "auto".to_owned(),
                MaxConnections::Fixed(n) => n.to_string(),
            },
            _ => unreachable!("{key}"),
        }
    }

    fn invalid_setting(err: &ConfigError) -> &str {
        match err {
            ConfigError::Invalid { setting, .. } => setting,
            other => panic!("not Invalid: {other:?}"),
        }
    }

    #[test]
    fn flag_beats_env_beats_file_beats_default() {
        // key, default, file TOML value, file value, env value, flag value
        for (key, default, file_toml, file, env, flag_value) in [
            (
                "region",
                "us-east-1",
                "\"ap-south-1\"",
                "ap-south-1",
                "eu-west-1",
                "us-west-2",
            ),
            (
                "api_addr",
                "0.0.0.0:9000",
                "\"127.0.0.1:9103\"",
                "127.0.0.1:9103",
                "127.0.0.1:9102",
                "127.0.0.1:9101",
            ),
            ("fsync", "true", "false", "false", "false", "true"),
            (
                "socket_buffer",
                "262144",
                "524288",
                "524288",
                "131072",
                "65536",
            ),
            ("max_connections", "auto", "9", "9", "8", "7"),
        ] {
            let toml = format!("{key} = {file_toml}");
            let var = env_var(key);
            let with_env = [ROOT_KEYS[0], ROOT_KEYS[1], (var.as_str(), env)];
            let flags = [(flag(key), flag_value)];
            let flags: Vec<(&str, &str)> = flags.iter().map(|(f, v)| (f.as_str(), *v)).collect();
            for (loaded, expected, expected_source) in [
                (load(&[], &ROOT_KEYS, None), default, Source::Default),
                (load(&[], &ROOT_KEYS, Some(&toml)), file, Source::File),
                (load(&[], &with_env, None), env, Source::Env),
                (load(&flags, &ROOT_KEYS, None), flag_value, Source::Flag),
                (
                    load(&flags, &with_env, Some(&toml)),
                    flag_value,
                    Source::Flag,
                ),
                (load(&[], &with_env, Some(&toml)), env, Source::Env),
            ] {
                let loaded = loaded.unwrap();
                assert_eq!(shown(&loaded.config, key), expected, "{key}");
                assert_eq!(source(&loaded, key), expected_source, "{key}");
            }
        }
    }

    #[test]
    fn defaults() {
        let loaded = load(&[], &ROOT_KEYS, None).unwrap();
        let c = &loaded.config;
        assert_eq!(c.root_access_key, "ak");
        assert_eq!(c.root_secret_key, "sk");
        assert_eq!(c.data_dir, PathBuf::from("/data"));
        assert_eq!(c.region, "us-east-1");
        assert_eq!(c.domain, None);
        assert_eq!(c.api_addr, "0.0.0.0:9000".parse::<SocketAddr>().unwrap());
        assert_eq!(
            c.website_addr,
            "0.0.0.0:9001".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(c.website_domain, "s3-website.localhost");
        assert!(c.fsync);
        assert_eq!(c.log_format, LogFormat::Text);
        assert_eq!(c.socket_buffer, 262_144);
        assert_eq!(c.account_id, "000000000000");
        assert!(!c.trust_forwarded_proto);
        assert!(c.default_public_access_block);
        assert!(!c.log_s3s_debug);
        assert_eq!(c.bootstrap, None);
        assert_eq!(c.max_connections, MaxConnections::Auto);
        assert_eq!(loaded.file, None);
        assert!(loaded.overrides.is_empty());
        let keys: Vec<&str> = loaded.sources.iter().map(|(k, _)| *k).collect();
        assert_eq!(keys, KEYS);
        for (key, source) in &loaded.sources {
            let expected = if key.starts_with("root_") {
                Source::Env
            } else {
                Source::Default
            };
            assert_eq!(*source, expected, "{key}");
        }
    }

    #[test]
    fn every_key_has_a_flag() {
        let command = Cli::command();
        let longs: Vec<&str> = command
            .get_arguments()
            .filter_map(|a| a.get_long())
            .collect();
        for key in KEYS {
            assert!(longs.contains(&flag(key).as_str()), "{key}: {longs:?}");
        }
        assert!(longs.contains(&"config"), "{longs:?}");
        for long in longs {
            if !["config", "help", "version"].contains(&long) {
                assert!(KEYS.iter().any(|key| flag(key) == long), "{long}");
            }
        }
    }

    #[test]
    fn file_values() {
        let loaded = with_file(
            &ROOT_KEYS,
            r#"
            data_dir = "/srv/mucket"
            domain = "s3.example.test"
            log_format = "json"
            "#,
        )
        .unwrap();
        assert_eq!(loaded.config.data_dir, PathBuf::from("/srv/mucket"));
        assert_eq!(loaded.config.domain.as_deref(), Some("s3.example.test"));
        assert_eq!(loaded.config.log_format, LogFormat::Json);
        for key in ["data_dir", "domain", "log_format"] {
            assert_eq!(source(&loaded, key), Source::File, "{key}");
        }
        assert_eq!(loaded.file, Some(PathBuf::from(FILE)));

        let loaded = load(
            &[("log-format", "text")],
            &[ROOT_KEYS[0], ROOT_KEYS[1], ("MUCKET_LOG_FORMAT", "json")],
            None,
        )
        .unwrap();
        assert_eq!(loaded.config.log_format, LogFormat::Text);
        assert_eq!(source(&loaded, "log_format"), Source::Flag);
    }

    #[test]
    fn empty_flag_and_empty_env_are_unset() {
        let loaded = load(
            &[("domain", "")],
            &[ROOT_KEYS[0], ROOT_KEYS[1], ("MUCKET_DOMAIN", "a.example")],
            None,
        )
        .unwrap();
        assert_eq!(loaded.config.domain.as_deref(), Some("a.example"));
        assert_eq!(source(&loaded, "domain"), Source::Env);
        assert!(loaded.overrides.is_empty());

        let loaded = load(
            &[("domain", "")],
            &[ROOT_KEYS[0], ROOT_KEYS[1], ("MUCKET_DOMAIN", "")],
            None,
        )
        .unwrap();
        assert_eq!(loaded.config.domain, None);
        assert_eq!(source(&loaded, "domain"), Source::Default);

        let loaded = load(
            &[("region", "")],
            &[ROOT_KEYS[0], ROOT_KEYS[1], ("MUCKET_REGION", "")],
            Some("region = \"eu-west-1\""),
        )
        .unwrap();
        assert_eq!(loaded.config.region, "eu-west-1");
        assert_eq!(source(&loaded, "region"), Source::File);

        let loaded = load_from(
            &["--config="],
            &[ROOT_KEYS[0], ROOT_KEYS[1], (CONFIG_VAR, "")],
            &[],
        )
        .unwrap();
        assert_eq!(loaded.file, None);
    }

    #[test]
    fn boolean_forms() {
        for key in BOOLEANS {
            for (value, expected) in [
                ("true", true),
                ("on", true),
                ("1", true),
                ("false", false),
                ("off", false),
                ("0", false),
            ] {
                let loaded = load(&[(&flag(key), value)], &ROOT_KEYS, None).unwrap();
                assert_eq!(
                    shown(&loaded.config, key),
                    expected.to_string(),
                    "--{key} {value}"
                );
                assert_eq!(source(&loaded, key), Source::Flag);
                let var = env_var(key);
                let loaded = load(&[], &[ROOT_KEYS[0], ROOT_KEYS[1], (&var, value)], None).unwrap();
                assert_eq!(
                    shown(&loaded.config, key),
                    expected.to_string(),
                    "{var}={value}"
                );
                assert_eq!(source(&loaded, key), Source::Env);
            }
            for (toml, expected) in [
                ("true", true),
                ("1", true),
                ("\"on\"", true),
                ("false", false),
                ("0", false),
                ("\"off\"", false),
            ] {
                let loaded = with_file(&ROOT_KEYS, &format!("{key} = {toml}")).unwrap();
                assert_eq!(
                    shown(&loaded.config, key),
                    expected.to_string(),
                    "{key} = {toml}"
                );
                assert_eq!(source(&loaded, key), Source::File);
            }
            let err = load(&[(&flag(key), "yes")], &ROOT_KEYS, None).unwrap_err();
            assert_eq!(invalid_setting(&err), format!("--{}", flag(key)));
            let var = env_var(key);
            let err = load(&[], &[ROOT_KEYS[0], ROOT_KEYS[1], (&var, "yes")], None).unwrap_err();
            assert_eq!(invalid_setting(&err), var);
            for toml in ["\"yes\"", "2", "1.0"] {
                let err = with_file(&ROOT_KEYS, &format!("{key} = {toml}")).unwrap_err();
                assert_eq!(invalid_setting(&err), format!("{key} in {FILE}"), "{toml}");
            }
        }
    }

    #[test]
    fn invalid_value_in_any_layer_is_an_error_naming_it() {
        let err = load(&[("api-addr", "nowhere")], &ROOT_KEYS, None).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("--api-addr") && msg.contains("nowhere"),
            "{msg}"
        );

        let err = load(
            &[("api-addr", "127.0.0.1:9100")],
            &[ROOT_KEYS[0], ROOT_KEYS[1], ("MUCKET_API_ADDR", "nowhere")],
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("MUCKET_API_ADDR"), "{err}");

        let err = load(
            &[],
            &[
                ROOT_KEYS[0],
                ROOT_KEYS[1],
                ("MUCKET_API_ADDR", "127.0.0.1:9100"),
            ],
            Some("api_addr = 9000"),
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("api_addr") && msg.contains(FILE), "{msg}");

        let err = load(&[("region", "us-west-2")], &ROOT_KEYS, Some("region = 5")).unwrap_err();
        assert_eq!(invalid_setting(&err), format!("region in {FILE}"));
    }

    #[test]
    fn missing_root_key_names_all_three_spellings() {
        let err = load(&[], &[ROOT_KEYS[1]], None).unwrap_err();
        assert!(
            matches!(
                err,
                ConfigError::Missing {
                    key: "root_access_key"
                }
            ),
            "{err:?}"
        );
        let msg = err.to_string();
        for spelling in [
            "--root-access-key",
            "MUCKET_ROOT_ACCESS_KEY",
            "root_access_key",
        ] {
            assert!(msg.contains(spelling), "{spelling}: {msg}");
        }
        let loaded = load(&[("root-access-key", "flagak")], &[ROOT_KEYS[1]], None).unwrap();
        assert_eq!(loaded.config.root_access_key, "flagak");
        assert_eq!(source(&loaded, "root_access_key"), Source::Flag);
    }

    #[test]
    fn both_credentials_may_come_from_the_file() {
        let loaded = with_file(
            &[],
            "root_access_key = \"fileak\"\nroot_secret_key = \"filesk\"\n",
        )
        .unwrap();
        assert_eq!(loaded.config.root_access_key, "fileak");
        assert_eq!(loaded.config.root_secret_key, "filesk");
        assert_eq!(source(&loaded, "root_access_key"), Source::File);
        assert_eq!(source(&loaded, "root_secret_key"), Source::File);
    }

    #[test]
    fn flag_overriding_a_different_env_value_is_reported() {
        let loaded = load(
            &[("region", "us-west-2")],
            &[ROOT_KEYS[0], ROOT_KEYS[1], ("MUCKET_REGION", "eu-west-1")],
            None,
        )
        .unwrap();
        assert_eq!(
            loaded.overrides,
            [Override {
                key: "region",
                flag: "us-west-2".to_owned(),
                env: "eu-west-1".to_owned(),
            }]
        );
        let loaded = load(
            &[("region", "us-west-2")],
            &[ROOT_KEYS[0], ROOT_KEYS[1], ("MUCKET_REGION", "us-west-2")],
            None,
        )
        .unwrap();
        assert!(loaded.overrides.is_empty());
        let loaded = load(&[("region", "us-west-2")], &ROOT_KEYS, None).unwrap();
        assert!(loaded.overrides.is_empty());
    }

    #[test]
    fn hyphen_leading_values() {
        for argv in [
            &["mucket", "--root-secret-key", "-abc"][..],
            &["mucket", "--root-secret-key=-abc"],
        ] {
            let cli = Cli::try_parse_from(argv).unwrap();
            assert_eq!(
                cli.settings.root_secret_key.as_deref(),
                Some("-abc"),
                "{argv:?}"
            );
        }
    }

    #[test]
    fn repeated_flag_last_wins() {
        let loaded = load_from(&["--region", "a-1", "--region", "b-2"], &ROOT_KEYS, &[]).unwrap();
        assert_eq!(loaded.config.region, "b-2");
        let cli = Cli::try_parse_from([
            "mucket",
            "--region",
            "a-1",
            "healthcheck",
            "--region",
            "b-2",
            "--region",
            "c-3",
        ])
        .unwrap();
        assert!(matches!(cli.command, Some(Command::Healthcheck)));
        assert_eq!(cli.settings.region.as_deref(), Some("c-3"));
    }

    #[test]
    fn resolve_api_addr_needs_no_root_keys() {
        let resolve = |env: &[(&str, &str)]| {
            let env = map(env);
            resolve_api_addr(
                &SettingArgs::default(),
                |k| env.get(k).cloned(),
                |_| Err(io::Error::from(io::ErrorKind::NotFound)),
                |_| false,
            )
        };
        let addr: SocketAddr = "127.0.0.1:9100".parse().unwrap();
        assert_eq!(
            resolve(&[("MUCKET_API_ADDR", "127.0.0.1:9100")]).unwrap(),
            addr
        );
        assert_eq!(
            resolve(&[
                ("MUCKET_API_ADDR", "127.0.0.1:9100"),
                ("MUCKET_REGION", "Bad Region")
            ])
            .unwrap(),
            addr
        );
        assert_eq!(resolve(&[]).unwrap(), DEFAULT_API_ADDR);
        let err = resolve(&[("MUCKET_API_ADDR", "nowhere")]).unwrap_err();
        assert_eq!(invalid_setting(&err), "MUCKET_API_ADDR");
    }

    #[test]
    fn socket_buffer_below_the_minimum_names_the_bound() {
        let err = load(
            &[],
            &[ROOT_KEYS[0], ROOT_KEYS[1], ("MUCKET_SOCKET_BUFFER", "1")],
            None,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("MUCKET_SOCKET_BUFFER") && err.contains("65536"),
            "{err}"
        );
        let err = with_file(&ROOT_KEYS, "socket_buffer = 1")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("socket_buffer") && err.contains("65536"),
            "{err}"
        );
    }

    #[test]
    fn socket_buffer_accepts_an_integer_or_a_string_of_digits() {
        for (toml, bytes) in [
            ("socket_buffer = 0", 0),
            ("socket_buffer = 65536", 65_536),
            ("socket_buffer = \"2097152\"", 2_097_152),
            ("socket_buffer = 2147483647", 2_147_483_647),
        ] {
            let loaded = with_file(&ROOT_KEYS, toml).unwrap();
            assert_eq!(loaded.config.socket_buffer, bytes, "{toml}");
        }
        let loaded = load(&[("socket-buffer", "524288")], &ROOT_KEYS, None).unwrap();
        assert_eq!(loaded.config.socket_buffer, 524_288);
    }

    #[test]
    fn default_path_is_read_when_present() {
        let loaded = load_from(
            &[],
            &ROOT_KEYS,
            &[(DEFAULT_CONFIG_PATH, "region = \"eu-west-1\"")],
        )
        .unwrap();
        assert_eq!(loaded.config.region, "eu-west-1");
        assert_eq!(loaded.file, Some(PathBuf::from(DEFAULT_CONFIG_PATH)));
    }

    #[test]
    fn explicit_config_path_wins_over_default_path() {
        let files = [
            (FILE, "region = \"eu-west-1\""),
            ("/flag/mucket.toml", "region = \"us-west-2\""),
            (DEFAULT_CONFIG_PATH, "region = \"ap-south-1\""),
        ];
        let loaded = load_from(
            &[],
            &[ROOT_KEYS[0], ROOT_KEYS[1], (CONFIG_VAR, FILE)],
            &files,
        )
        .unwrap();
        assert_eq!(loaded.config.region, "eu-west-1");
        assert_eq!(loaded.file, Some(PathBuf::from(FILE)));

        let loaded = load_from(
            &["--config", "/flag/mucket.toml"],
            &[ROOT_KEYS[0], ROOT_KEYS[1], (CONFIG_VAR, FILE)],
            &files,
        )
        .unwrap();
        assert_eq!(loaded.config.region, "us-west-2");
        assert_eq!(loaded.file, Some(PathBuf::from("/flag/mucket.toml")));
    }

    #[test]
    fn missing_explicit_config_file_is_an_error_naming_the_path() {
        let err = load_from(&["--config", "/nope/mucket.toml"], &ROOT_KEYS, &[]).unwrap_err();
        assert!(matches!(err, ConfigError::ReadFile { .. }), "{err:?}");
        assert!(err.to_string().contains("/nope/mucket.toml"), "{err}");
    }

    #[test]
    fn unknown_key_is_an_error_naming_the_file_and_key() {
        let err = with_file(&ROOT_KEYS, "region = \"eu-west-1\"\nregoin = \"x\"\n").unwrap_err();
        assert!(
            matches!(&err, ConfigError::UnknownKey { key, .. } if key == "regoin"),
            "{err:?}"
        );
        let msg = err.to_string();
        assert!(msg.contains(FILE) && msg.contains("regoin"), "{msg}");
    }

    #[test]
    fn malformed_file_is_an_error_naming_the_file_and_line() {
        let err = with_file(&ROOT_KEYS, "region = \"eu-west-1\"\nfsync = ").unwrap_err();
        assert!(matches!(err, ConfigError::Parse { .. }), "{err:?}");
        let msg = err.to_string();
        assert!(msg.contains(FILE) && msg.contains("line 2"), "{msg}");
    }

    #[test]
    fn bad_value_in_file_names_the_file_and_key() {
        for (toml, key) in [
            ("fsync = \"maybe\"", "fsync"),
            ("fsync = 2", "fsync"),
            ("api_addr = 9000", "api_addr"),
            ("api_addr = \"localhost\"", "api_addr"),
            ("log_format = \"yaml\"", "log_format"),
            ("region = \"EU-WEST-1\"", "region"),
            ("data_dir = \"\"", "data_dir"),
            ("root_secret_key = 42", "root_secret_key"),
            ("socket_buffer = -1", "socket_buffer"),
            ("socket_buffer = 1", "socket_buffer"),
            ("socket_buffer = 65535", "socket_buffer"),
            ("socket_buffer = 2147483648", "socket_buffer"),
            ("socket_buffer = \"1MiB\"", "socket_buffer"),
            ("socket_buffer = true", "socket_buffer"),
            ("socket_buffer = 1.5", "socket_buffer"),
        ] {
            let err = with_file(&ROOT_KEYS, toml).unwrap_err();
            assert_eq!(invalid_setting(&err), format!("{key} in {FILE}"), "{toml}");
        }
    }

    #[test]
    fn bad_env_and_flag_values_are_errors_naming_them() {
        for (key, value) in [
            ("fsync", "maybe"),
            ("log_format", "yaml"),
            ("api_addr", "nowhere"),
            ("region", "Us-East-1"),
            ("socket_buffer", "-1"),
            ("socket_buffer", "1"),
            ("socket_buffer", "65535"),
            ("socket_buffer", "+1024"),
            ("socket_buffer", "1 MiB"),
            ("socket_buffer", "4294967296"),
        ] {
            let var = env_var(key);
            let err = load(&[], &[ROOT_KEYS[0], ROOT_KEYS[1], (&var, value)], None).unwrap_err();
            assert_eq!(invalid_setting(&err), var, "{var}={value}");
            assert!(err.to_string().contains(&var), "{err}");
            let err = load(&[(&flag(key), value)], &ROOT_KEYS, None).unwrap_err();
            assert_eq!(
                invalid_setting(&err),
                format!("--{}", flag(key)),
                "{key} {value}"
            );
        }
    }

    #[test]
    fn website_settings() {
        let loaded = load(
            &[],
            &[
                ROOT_KEYS[0],
                ROOT_KEYS[1],
                ("MUCKET_WEBSITE_ADDR", "127.0.0.1:1234"),
                ("MUCKET_WEBSITE_DOMAIN", "Sites.Example"),
            ],
            None,
        )
        .unwrap();
        assert_eq!(
            loaded.config.website_addr,
            "127.0.0.1:1234".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(loaded.config.website_domain, "sites.example");
        assert_eq!(source(&loaded, "website_addr"), Source::Env);
        assert_eq!(source(&loaded, "website_domain"), Source::Env);

        let loaded = with_file(
            &ROOT_KEYS,
            "website_addr = \"[::1]:9101\"\nwebsite_domain = \"web.example.test\"\n",
        )
        .unwrap();
        assert_eq!(
            loaded.config.website_addr,
            "[::1]:9101".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(loaded.config.website_domain, "web.example.test");
        assert_eq!(source(&loaded, "website_addr"), Source::File);
        assert_eq!(source(&loaded, "website_domain"), Source::File);

        for (var, value) in [
            ("MUCKET_WEBSITE_ADDR", "nowhere"),
            ("MUCKET_WEBSITE_ADDR", "9001"),
            ("MUCKET_WEBSITE_DOMAIN", "bad domain"),
            ("MUCKET_WEBSITE_DOMAIN", "web.example:9001"),
            ("MUCKET_WEBSITE_DOMAIN", "a..b"),
        ] {
            let err = load(&[], &[ROOT_KEYS[0], ROOT_KEYS[1], (var, value)], None).unwrap_err();
            assert_eq!(invalid_setting(&err), var, "{var}={value}");
        }
        for (toml, key) in [
            ("website_addr = 9001", "website_addr"),
            ("website_domain = \"bad domain\"", "website_domain"),
            ("website_domain = \"\"", "website_domain"),
        ] {
            let err = with_file(&ROOT_KEYS, toml).unwrap_err();
            assert_eq!(invalid_setting(&err), format!("{key} in {FILE}"), "{toml}");
        }
    }

    #[test]
    fn listeners_need_different_addresses() {
        for (flags, env, file) in [
            (
                &[][..],
                &[
                    ("MUCKET_API_ADDR", "127.0.0.1:9100"),
                    ("MUCKET_WEBSITE_ADDR", "127.0.0.1:9100"),
                ][..],
                None,
            ),
            (&[], &[("MUCKET_API_ADDR", "0.0.0.0:9001")], None),
            (&[("website-addr", "0.0.0.0:9000")], &[], None),
            (
                &[],
                &[],
                Some("api_addr = \"[::1]:9100\"\nwebsite_addr = \"[::1]:9100\"\n"),
            ),
        ] {
            let mut all = ROOT_KEYS.to_vec();
            all.extend_from_slice(env);
            let err = load(flags, &all, file).unwrap_err();
            assert!(matches!(err, ConfigError::SameAddress { .. }), "{err:?}");
            let msg = err.to_string();
            for spelling in [
                "--api-addr",
                "MUCKET_API_ADDR",
                "--website-addr",
                "MUCKET_WEBSITE_ADDR",
            ] {
                assert!(msg.contains(spelling), "{spelling}: {msg}");
            }
        }
        let loaded = load(
            &[("api-addr", "127.0.0.1:0"), ("website-addr", "127.0.0.1:0")],
            &ROOT_KEYS,
            None,
        );
        assert!(loaded.is_ok(), "{loaded:?}");
    }

    #[test]
    fn account_id_setting() {
        let loaded = load(&[("account-id", "123456789012")], &ROOT_KEYS, None).unwrap();
        assert_eq!(loaded.config.account_id, "123456789012");
        assert_eq!(source(&loaded, "account_id"), Source::Flag);

        let loaded = with_file(&ROOT_KEYS, "account_id = \"111122223333\"").unwrap();
        assert_eq!(loaded.config.account_id, "111122223333");
        assert_eq!(source(&loaded, "account_id"), Source::File);

        for bad in ["12345", "12345678901a", "1234567890123"] {
            let err = load(
                &[],
                &[ROOT_KEYS[0], ROOT_KEYS[1], ("MUCKET_ACCOUNT_ID", bad)],
                None,
            )
            .unwrap_err();
            assert_eq!(invalid_setting(&err), "MUCKET_ACCOUNT_ID", "{bad}");
            let err = with_file(&ROOT_KEYS, &format!("account_id = \"{bad}\"")).unwrap_err();
            assert_eq!(
                invalid_setting(&err),
                format!("account_id in {FILE}"),
                "{bad}"
            );
        }
        let err = with_file(&ROOT_KEYS, "account_id = 123456789012").unwrap_err();
        assert_eq!(invalid_setting(&err), format!("account_id in {FILE}"));
    }

    #[test]
    fn bootstrap_setting() {
        let loaded = load(
            &[],
            &[
                ROOT_KEYS[0],
                ROOT_KEYS[1],
                ("MUCKET_BOOTSTRAP", "/etc/mucket/bootstrap.toml"),
            ],
            None,
        )
        .unwrap();
        assert_eq!(
            loaded.config.bootstrap,
            Some(PathBuf::from("/etc/mucket/bootstrap.toml"))
        );
        assert_eq!(source(&loaded, "bootstrap"), Source::Env);

        let loaded = load(
            &[],
            &[ROOT_KEYS[0], ROOT_KEYS[1], ("MUCKET_BOOTSTRAP", "")],
            Some("bootstrap = \"/srv/boot.toml\""),
        )
        .unwrap();
        assert_eq!(
            loaded.config.bootstrap,
            Some(PathBuf::from("/srv/boot.toml"))
        );
        assert_eq!(source(&loaded, "bootstrap"), Source::File);

        let err = with_file(&ROOT_KEYS, "bootstrap = 1").unwrap_err();
        assert_eq!(invalid_setting(&err), format!("bootstrap in {FILE}"));
    }

    #[test]
    fn max_connections_setting() {
        for (value, expected) in [
            ("auto", MaxConnections::Auto),
            ("7", MaxConnections::Fixed(7)),
            ("65536", MaxConnections::Fixed(65_536)),
        ] {
            let loaded = load(
                &[],
                &[
                    ROOT_KEYS[0],
                    ROOT_KEYS[1],
                    ("MUCKET_MAX_CONNECTIONS", value),
                ],
                None,
            )
            .unwrap();
            assert_eq!(loaded.config.max_connections, expected, "{value}");
            assert_eq!(source(&loaded, "max_connections"), Source::Env);
        }
        for (toml, expected) in [
            ("max_connections = 300", MaxConnections::Fixed(300)),
            ("max_connections = \"300\"", MaxConnections::Fixed(300)),
            ("max_connections = \"auto\"", MaxConnections::Auto),
        ] {
            let loaded = with_file(&ROOT_KEYS, toml).unwrap();
            assert_eq!(loaded.config.max_connections, expected, "{toml}");
            assert_eq!(source(&loaded, "max_connections"), Source::File);
        }
        for value in ["0", "65537", "many", "-1", "Auto"] {
            let err = load(&[("max-connections", value)], &ROOT_KEYS, None)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("--max-connections") && err.contains("1 to 65536"),
                "{value}: {err}"
            );
        }
        for toml in [
            "max_connections = 0",
            "max_connections = 65537",
            "max_connections = \"many\"",
            "max_connections = true",
            "max_connections = 1.5",
        ] {
            let err = with_file(&ROOT_KEYS, toml).unwrap_err();
            assert_eq!(
                invalid_setting(&err),
                format!("max_connections in {FILE}"),
                "{toml}"
            );
        }
    }

    #[test]
    fn shipped_container_config_parses() {
        let loaded = with_file(&ROOT_KEYS, include_str!("../../../docker/mucket.toml")).unwrap();
        assert!(!loaded.config.default_public_access_block);
        assert_eq!(source(&loaded, "default_public_access_block"), Source::File);
        assert_eq!(loaded.config.account_id, "000000000000");
        assert_eq!(
            loaded.config.website_addr,
            "0.0.0.0:9001".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(source(&loaded, "website_addr"), Source::File);
    }

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Capture {
        type Writer = Capture;

        fn make_writer(&'a self) -> Capture {
            self.clone()
        }
    }

    #[test]
    fn log_reports_each_value_and_source_and_overrides() {
        let loaded = load(
            &[("region", "us-west-2")],
            &[ROOT_KEYS[0], ("MUCKET_REGION", "eu-west-1")],
            Some("root_secret_key = \"filesk\""),
        )
        .unwrap();
        let capture = Capture::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(capture.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || loaded.log());
        let logged = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = logged.lines().collect();
        assert_eq!(lines.len(), 2, "{logged}");
        for field in [
            r#""message":"configuration loaded""#,
            r#""config_file":"/cfg/mucket.toml""#,
            r#""root_access_key":"ak (env)""#,
            r#""root_secret_key":"filesk (file)""#,
            r#""region":"us-west-2 (flag)""#,
            r#""socket_buffer":"262144 (default)""#,
            r#""domain":"unset (default)""#,
            r#""max_connections":"auto (default)""#,
        ] {
            assert!(lines[0].contains(field), "{field}: {}", lines[0]);
        }
        for field in [
            r#""level":"WARN""#,
            r#""setting":"region""#,
            r#""flag":"us-west-2""#,
            r#""env":"eu-west-1""#,
        ] {
            assert!(lines[1].contains(field), "{field}: {}", lines[1]);
        }
    }
}
