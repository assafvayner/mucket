use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use s3s::host::SingleDomain;
use s3s::region::Region;
use serde::Deserialize;
use toml::Value;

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

#[derive(Clone)]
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

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("root_access_key", &self.root_access_key)
            .field("root_secret_key", &"<redacted>")
            .field("data_dir", &self.data_dir)
            .field("region", &self.region)
            .field("domain", &self.domain)
            .field("api_addr", &self.api_addr)
            .field("website_addr", &self.website_addr)
            .field("website_domain", &self.website_domain)
            .field("fsync", &self.fsync)
            .field("log_format", &self.log_format)
            .field("socket_buffer", &self.socket_buffer)
            .field("account_id", &self.account_id)
            .field("trust_forwarded_proto", &self.trust_forwarded_proto)
            .field(
                "default_public_access_block",
                &self.default_public_access_block,
            )
            .field("log_s3s_debug", &self.log_s3s_debug)
            .field("bootstrap", &self.bootstrap)
            .field("max_connections", &self.max_connections)
            .finish()
    }
}

/// Where a setting's value came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Env,
    File,
    Default,
}

impl Source {
    pub fn as_str(self) -> &'static str {
        match self {
            Source::Env => "env",
            Source::File => "file",
            Source::Default => "default",
        }
    }
}

/// The config file that was read, if any, and the source of every setting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sources {
    pub file: Option<PathBuf>,
    pub root_access_key: Source,
    pub root_secret_key: Source,
    pub data_dir: Source,
    pub region: Source,
    pub domain: Source,
    pub api_addr: Source,
    pub website_addr: Source,
    pub website_domain: Source,
    pub fsync: Source,
    pub log_format: Source,
    pub socket_buffer: Source,
    pub account_id: Source,
    pub trust_forwarded_proto: Source,
    pub default_public_access_block: Source,
    pub log_s3s_debug: Source,
    pub bootstrap: Source,
    pub max_connections: Source,
}

impl Sources {
    pub fn log(&self) {
        tracing::info!(
            config_file = self.file.as_ref().map(|p| p.display().to_string()),
            root_access_key = self.root_access_key.as_str(),
            root_secret_key = self.root_secret_key.as_str(),
            data_dir = self.data_dir.as_str(),
            region = self.region.as_str(),
            domain = self.domain.as_str(),
            api_addr = self.api_addr.as_str(),
            website_addr = self.website_addr.as_str(),
            website_domain = self.website_domain.as_str(),
            fsync = self.fsync.as_str(),
            log_format = self.log_format.as_str(),
            socket_buffer = self.socket_buffer.as_str(),
            account_id = self.account_id.as_str(),
            trust_forwarded_proto = self.trust_forwarded_proto.as_str(),
            default_public_access_block = self.default_public_access_block.as_str(),
            log_s3s_debug = self.log_s3s_debug.as_str(),
            bootstrap = self.bootstrap.as_str(),
            max_connections = self.max_connections.as_str(),
            "configuration loaded"
        );
    }
}

#[derive(Debug)]
pub struct Loaded {
    pub config: Config,
    pub sources: Sources,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{var} must be set, in the environment or as {key} in the config file")]
    Missing {
        var: &'static str,
        key: &'static str,
    },
    #[error("{var}={value:?} is invalid: expected {expected}")]
    Invalid {
        var: &'static str,
        value: String,
        expected: &'static str,
    },
    #[error("reading config file {}: {source}", path.display())]
    ReadFile { path: PathBuf, source: io::Error },
    #[error("config file {}: {message}", path.display())]
    Parse { path: PathBuf, message: String },
    #[error("config file {}: {key} is invalid: expected {expected}", path.display())]
    InvalidKey {
        path: PathBuf,
        key: &'static str,
        expected: &'static str,
    },
    #[error(
        "MUCKET_API_ADDR (api_addr) and MUCKET_WEBSITE_ADDR (website_addr) are both {addr}: the \
         two listeners need different addresses"
    )]
    SameAddress { addr: SocketAddr },
}

impl Config {
    /// Resolves every setting from the environment, then the config file, then the built-in default.
    pub fn load(
        env: impl Fn(&str) -> Option<String>,
        read_file: impl Fn(&Path) -> io::Result<String>,
        default_path_exists: impl Fn(&Path) -> bool,
    ) -> Result<Loaded, ConfigError> {
        let env = |var: &str| env(var).filter(|v| !v.is_empty());
        let path = env(CONFIG_VAR).map(PathBuf::from).or_else(|| {
            let default = Path::new(DEFAULT_CONFIG_PATH);
            default_path_exists(default).then(|| default.to_path_buf())
        });
        let file = match &path {
            Some(path) => {
                let text = read_file(path).map_err(|source| ConfigError::ReadFile {
                    path: path.clone(),
                    source,
                })?;
                Some(parse_file(path, &text)?)
            }
            None => None,
        };
        let resolver = Resolver {
            env: &env,
            file: path.as_deref().zip(file.as_ref()),
        };

        let root_access_key = resolver.get(&ROOT_ACCESS_KEY, NON_EMPTY, non_empty)?;
        let root_secret_key = resolver.get(&ROOT_SECRET_KEY, NON_EMPTY, non_empty)?;
        let (data_dir, data_dir_src) = or_default(
            resolver.get(&DATA_DIR, NON_EMPTY, |raw| {
                non_empty(raw).map(PathBuf::from)
            })?,
            PathBuf::from(DEFAULT_DATA_DIR),
        );
        let (region, region_src) = or_default(
            resolver.get(
                &REGION,
                "a region name of lowercase letters, digits and hyphens",
                region,
            )?,
            DEFAULT_REGION.to_owned(),
        );
        let (domain, domain_src) = match resolver.get(&DOMAIN, "a domain name", domain)? {
            Some((domain, source)) => (Some(domain), source),
            None => (None, Source::Default),
        };
        let (api_addr, api_addr_src) = or_default(
            resolver.get(&API_ADDR, SOCKET_ADDR, socket_addr)?,
            DEFAULT_API_ADDR,
        );
        let (website_addr, website_addr_src) = or_default(
            resolver.get(&WEBSITE_ADDR, SOCKET_ADDR, socket_addr)?,
            DEFAULT_WEBSITE_ADDR,
        );
        if api_addr == website_addr && api_addr.port() != 0 {
            return Err(ConfigError::SameAddress { addr: api_addr });
        }
        let (website_domain, website_domain_src) = or_default(
            resolver.get(
                &WEBSITE_DOMAIN,
                "a domain name without a port",
                website_domain,
            )?,
            DEFAULT_WEBSITE_DOMAIN.to_owned(),
        );
        let (fsync, fsync_src) = or_default(resolver.get(&FSYNC, "on or off", on_off)?, true);
        let (log_format, log_format_src) = or_default(
            resolver.get(&LOG_FORMAT, "text or json", |raw| match raw {
                Raw::Str("text") => Some(LogFormat::Text),
                Raw::Str("json") => Some(LogFormat::Json),
                _ => None,
            })?,
            LogFormat::Text,
        );
        let (socket_buffer, socket_buffer_src) = or_default(
            resolver.get(
                &SOCKET_BUFFER,
                "0 (kernel autotuning) or a whole number of bytes from 65536 to 2147483647",
                socket_buffer,
            )?,
            DEFAULT_SOCKET_BUFFER,
        );
        let (account_id, account_id_src) = or_default(
            resolver.get(&ACCOUNT_ID, "a 12-digit account id", account_id)?,
            DEFAULT_ACCOUNT_ID.to_owned(),
        );
        let (trust_forwarded_proto, trust_forwarded_proto_src) = or_default(
            resolver.get(&TRUST_FORWARDED_PROTO, "0 or 1", zero_one)?,
            false,
        );
        let (log_s3s_debug, log_s3s_debug_src) =
            or_default(resolver.get(&LOG_S3S_DEBUG, "0 or 1", zero_one)?, false);
        let (default_public_access_block, default_public_access_block_src) = or_default(
            resolver.get(&DEFAULT_PUBLIC_ACCESS_BLOCK, "on or off", on_off)?,
            true,
        );
        let (bootstrap, bootstrap_src) = match resolver.get(&BOOTSTRAP, NON_EMPTY, |raw| {
            non_empty(raw).map(PathBuf::from)
        })? {
            Some((path, source)) => (Some(path), source),
            None => (None, Source::Default),
        };
        let (max_connections, max_connections_src) = or_default(
            resolver.get(
                &MAX_CONNECTIONS,
                "auto or a whole number from 1 to 65536",
                max_connections,
            )?,
            MaxConnections::Auto,
        );
        let (root_access_key, root_access_key_src) =
            root_access_key.ok_or_else(|| ROOT_ACCESS_KEY.missing())?;
        let (root_secret_key, root_secret_key_src) =
            root_secret_key.ok_or_else(|| ROOT_SECRET_KEY.missing())?;

        Ok(Loaded {
            config: Config {
                root_access_key,
                root_secret_key,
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
            },
            sources: Sources {
                file: path,
                root_access_key: root_access_key_src,
                root_secret_key: root_secret_key_src,
                data_dir: data_dir_src,
                region: region_src,
                domain: domain_src,
                api_addr: api_addr_src,
                website_addr: website_addr_src,
                website_domain: website_domain_src,
                fsync: fsync_src,
                log_format: log_format_src,
                socket_buffer: socket_buffer_src,
                account_id: account_id_src,
                trust_forwarded_proto: trust_forwarded_proto_src,
                default_public_access_block: default_public_access_block_src,
                log_s3s_debug: log_s3s_debug_src,
                bootstrap: bootstrap_src,
                max_connections: max_connections_src,
            },
        })
    }
}

const NON_EMPTY: &str = "a non-empty string";
const SOCKET_ADDR: &str = "an ip:port socket address";

fn socket_addr(raw: Raw<'_>) -> Option<SocketAddr> {
    match raw {
        Raw::Str(s) => s.parse().ok(),
        Raw::Bool(_) | Raw::Int(_) => None,
    }
}

fn zero_one(raw: Raw<'_>) -> Option<bool> {
    match raw {
        Raw::Str("1") | Raw::Bool(true) | Raw::Int(1) => Some(true),
        Raw::Str("0") | Raw::Bool(false) | Raw::Int(0) => Some(false),
        Raw::Str(_) | Raw::Int(_) => None,
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileValues {
    root_access_key: Option<Value>,
    root_secret_key: Option<Value>,
    data_dir: Option<Value>,
    region: Option<Value>,
    domain: Option<Value>,
    api_addr: Option<Value>,
    website_addr: Option<Value>,
    website_domain: Option<Value>,
    fsync: Option<Value>,
    log_format: Option<Value>,
    socket_buffer: Option<Value>,
    account_id: Option<Value>,
    trust_forwarded_proto: Option<Value>,
    default_public_access_block: Option<Value>,
    log_s3s_debug: Option<Value>,
    bootstrap: Option<Value>,
    max_connections: Option<Value>,
}

/// One setting: its environment variable, its config-file key and where the file keeps it.
struct Setting {
    var: &'static str,
    key: &'static str,
    in_file: fn(&FileValues) -> Option<&Value>,
}

impl Setting {
    fn missing(&self) -> ConfigError {
        ConfigError::Missing {
            var: self.var,
            key: self.key,
        }
    }
}

const ROOT_ACCESS_KEY: Setting = Setting {
    var: "MUCKET_ROOT_ACCESS_KEY",
    key: "root_access_key",
    in_file: |f| f.root_access_key.as_ref(),
};
const ROOT_SECRET_KEY: Setting = Setting {
    var: "MUCKET_ROOT_SECRET_KEY",
    key: "root_secret_key",
    in_file: |f| f.root_secret_key.as_ref(),
};
const DATA_DIR: Setting = Setting {
    var: "MUCKET_DATA_DIR",
    key: "data_dir",
    in_file: |f| f.data_dir.as_ref(),
};
const REGION: Setting = Setting {
    var: "MUCKET_REGION",
    key: "region",
    in_file: |f| f.region.as_ref(),
};
const DOMAIN: Setting = Setting {
    var: "MUCKET_DOMAIN",
    key: "domain",
    in_file: |f| f.domain.as_ref(),
};
const API_ADDR: Setting = Setting {
    var: "MUCKET_API_ADDR",
    key: "api_addr",
    in_file: |f| f.api_addr.as_ref(),
};
const WEBSITE_ADDR: Setting = Setting {
    var: "MUCKET_WEBSITE_ADDR",
    key: "website_addr",
    in_file: |f| f.website_addr.as_ref(),
};
const WEBSITE_DOMAIN: Setting = Setting {
    var: "MUCKET_WEBSITE_DOMAIN",
    key: "website_domain",
    in_file: |f| f.website_domain.as_ref(),
};
const FSYNC: Setting = Setting {
    var: "MUCKET_FSYNC",
    key: "fsync",
    in_file: |f| f.fsync.as_ref(),
};
const LOG_FORMAT: Setting = Setting {
    var: "MUCKET_LOG_FORMAT",
    key: "log_format",
    in_file: |f| f.log_format.as_ref(),
};
const SOCKET_BUFFER: Setting = Setting {
    var: "MUCKET_SOCKET_BUFFER",
    key: "socket_buffer",
    in_file: |f| f.socket_buffer.as_ref(),
};

const ACCOUNT_ID: Setting = Setting {
    var: "MUCKET_ACCOUNT_ID",
    key: "account_id",
    in_file: |f| f.account_id.as_ref(),
};
const TRUST_FORWARDED_PROTO: Setting = Setting {
    var: "MUCKET_TRUST_FORWARDED_PROTO",
    key: "trust_forwarded_proto",
    in_file: |f| f.trust_forwarded_proto.as_ref(),
};
const LOG_S3S_DEBUG: Setting = Setting {
    var: "MUCKET_LOG_S3S_DEBUG",
    key: "log_s3s_debug",
    in_file: |f| f.log_s3s_debug.as_ref(),
};
const BOOTSTRAP: Setting = Setting {
    var: "MUCKET_BOOTSTRAP",
    key: "bootstrap",
    in_file: |f| f.bootstrap.as_ref(),
};
const MAX_CONNECTIONS: Setting = Setting {
    var: "MUCKET_MAX_CONNECTIONS",
    key: "max_connections",
    in_file: |f| f.max_connections.as_ref(),
};
const DEFAULT_PUBLIC_ACCESS_BLOCK: Setting = Setting {
    var: "MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK",
    key: "default_public_access_block",
    in_file: |f| f.default_public_access_block.as_ref(),
};

/// A raw setting value: environment variables are strings, file values may also be booleans or integers.
#[derive(Clone, Copy)]
enum Raw<'a> {
    Str(&'a str),
    Bool(bool),
    Int(i64),
}

struct Resolver<'a> {
    env: &'a dyn Fn(&str) -> Option<String>,
    file: Option<(&'a Path, &'a FileValues)>,
}

impl Resolver<'_> {
    fn get<T>(
        &self,
        setting: &Setting,
        expected: &'static str,
        parse: impl Fn(Raw<'_>) -> Option<T>,
    ) -> Result<Option<(T, Source)>, ConfigError> {
        let from_file = self.file_value(setting, expected, &parse)?;
        match (self.env)(setting.var) {
            Some(value) => match parse(Raw::Str(&value)) {
                Some(parsed) => Ok(Some((parsed, Source::Env))),
                None => Err(ConfigError::Invalid {
                    var: setting.var,
                    value,
                    expected,
                }),
            },
            None => Ok(from_file.map(|parsed| (parsed, Source::File))),
        }
    }

    /// Validates the file's value even when the environment overrides it, so a bad file never goes unnoticed.
    fn file_value<T>(
        &self,
        setting: &Setting,
        expected: &'static str,
        parse: impl Fn(Raw<'_>) -> Option<T>,
    ) -> Result<Option<T>, ConfigError> {
        let Some((path, values)) = self.file else {
            return Ok(None);
        };
        let Some(value) = (setting.in_file)(values) else {
            return Ok(None);
        };
        let raw = match value {
            Value::String(s) => Some(Raw::Str(s)),
            Value::Boolean(b) => Some(Raw::Bool(*b)),
            Value::Integer(i) => Some(Raw::Int(*i)),
            _ => None,
        };
        raw.and_then(parse)
            .map(Some)
            .ok_or_else(|| ConfigError::InvalidKey {
                path: path.to_path_buf(),
                key: setting.key,
                expected,
            })
    }
}

fn parse_file(path: &Path, text: &str) -> Result<FileValues, ConfigError> {
    toml::from_str(text).map_err(|error| {
        let line = error
            .span()
            .map(|span| text[..span.start].matches('\n').count() + 1);
        let message = match line {
            Some(line) => format!("line {line}: {}", error.message()),
            None => error.message().to_owned(),
        };
        ConfigError::Parse {
            path: path.to_path_buf(),
            message,
        }
    })
}

fn or_default<T>(resolved: Option<(T, Source)>, default: T) -> (T, Source) {
    resolved.unwrap_or((default, Source::Default))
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

/// A `MUCKET_DOMAIN`-valid name without a port, lowercased: website hosts are matched against it
/// after `website_host` lowercases them.
fn website_domain(raw: Raw<'_>) -> Option<String> {
    let s = domain(raw)?;
    (!s.contains(':')).then(|| s.to_ascii_lowercase())
}

fn on_off(raw: Raw<'_>) -> Option<bool> {
    match raw {
        Raw::Str("on") | Raw::Bool(true) => Some(true),
        Raw::Str("off") | Raw::Bool(false) => Some(false),
        Raw::Str(_) | Raw::Int(_) => None,
    }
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

    use tracing_subscriber::fmt::MakeWriter;

    use super::*;

    const KEYS: [(&str, &str); 2] = [
        ("MUCKET_ROOT_ACCESS_KEY", "ak"),
        ("MUCKET_ROOT_SECRET_KEY", "sk"),
    ];
    const FILE: &str = "/cfg/mucket.toml";

    fn map(entries: &[(&str, &str)]) -> HashMap<String, String> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    /// Loads with `vars` as the environment and `files` as the only files on disk.
    fn load(vars: &[(&str, &str)], files: &[(&str, &str)]) -> Result<Loaded, ConfigError> {
        let vars = map(vars);
        let files = map(files);
        Config::load(
            |k| vars.get(k).cloned(),
            |p| {
                files
                    .get(p.to_str().unwrap())
                    .cloned()
                    .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))
            },
            |p| files.contains_key(p.to_str().unwrap()),
        )
    }

    fn with_file(vars: &[(&str, &str)], toml: &str) -> Result<Loaded, ConfigError> {
        let mut vars = vars.to_vec();
        vars.push((CONFIG_VAR, FILE));
        load(&vars, &[(FILE, toml)])
    }

    #[test]
    fn defaults() {
        let loaded = load(&KEYS, &[]).unwrap();
        let c = loaded.config;
        assert_eq!(c.root_access_key, "ak");
        assert_eq!(c.root_secret_key, "sk");
        assert_eq!(c.data_dir, PathBuf::from("/data"));
        assert_eq!(c.region, "us-east-1");
        assert_eq!(c.api_addr, "0.0.0.0:9000".parse::<SocketAddr>().unwrap());
        assert!(c.fsync);
        assert_eq!(c.domain, None);
        assert_eq!(c.log_format, LogFormat::Text);
        assert_eq!(c.socket_buffer, 262_144);
        assert_eq!(
            loaded.sources,
            Sources {
                file: None,
                root_access_key: Source::Env,
                root_secret_key: Source::Env,
                data_dir: Source::Default,
                region: Source::Default,
                domain: Source::Default,
                api_addr: Source::Default,
                website_addr: Source::Default,
                website_domain: Source::Default,
                fsync: Source::Default,
                log_format: Source::Default,
                socket_buffer: Source::Default,
                account_id: Source::Default,
                trust_forwarded_proto: Source::Default,
                default_public_access_block: Source::Default,
                log_s3s_debug: Source::Default,
                bootstrap: Source::Default,
                max_connections: Source::Default,
            }
        );
    }

    #[test]
    fn env_beats_file() {
        let mut vars = KEYS.to_vec();
        vars.extend([
            ("MUCKET_REGION", "us-west-2"),
            ("MUCKET_FSYNC", "on"),
            ("MUCKET_LOG_FORMAT", "text"),
            ("MUCKET_SOCKET_BUFFER", "0"),
        ]);
        let loaded = with_file(
            &vars,
            "region = \"eu-west-1\"\nfsync = false\nlog_format = \"json\"\nsocket_buffer = 262144\n",
        )
        .unwrap();
        assert_eq!(loaded.config.region, "us-west-2");
        assert!(loaded.config.fsync);
        assert_eq!(loaded.config.log_format, LogFormat::Text);
        assert_eq!(loaded.sources.region, Source::Env);
        assert_eq!(loaded.sources.fsync, Source::Env);
        assert_eq!(loaded.sources.log_format, Source::Env);
        assert_eq!(loaded.config.socket_buffer, 0);
        assert_eq!(loaded.sources.socket_buffer, Source::Env);
        assert_eq!(loaded.sources.file, Some(PathBuf::from(FILE)));
    }

    #[test]
    fn file_beats_default() {
        let loaded = with_file(
            &KEYS,
            r#"
            data_dir = "/srv/mucket"
            region = "eu-west-1"
            domain = "s3.example.test"
            api_addr = "127.0.0.1:9100"
            fsync = "off"
            log_format = "json"
            socket_buffer = 262144
            "#,
        )
        .unwrap();
        let c = loaded.config;
        assert_eq!(c.data_dir, PathBuf::from("/srv/mucket"));
        assert_eq!(c.region, "eu-west-1");
        assert_eq!(c.domain.as_deref(), Some("s3.example.test"));
        assert_eq!(c.api_addr, "127.0.0.1:9100".parse::<SocketAddr>().unwrap());
        assert!(!c.fsync);
        assert_eq!(c.log_format, LogFormat::Json);
        assert_eq!(c.socket_buffer, 262_144);
        let s = loaded.sources;
        for source in [
            s.data_dir,
            s.region,
            s.domain,
            s.api_addr,
            s.fsync,
            s.log_format,
            s.socket_buffer,
        ] {
            assert_eq!(source, Source::File);
        }
    }

    #[test]
    fn fsync_accepts_a_toml_boolean() {
        assert!(!with_file(&KEYS, "fsync = false").unwrap().config.fsync);
        assert!(with_file(&KEYS, "fsync = true").unwrap().config.fsync);
    }

    #[test]
    fn socket_buffer_below_the_minimum_names_the_bound() {
        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_SOCKET_BUFFER", "1"));
        let err = load(&vars, &[]).unwrap_err().to_string();
        assert!(
            err.contains("MUCKET_SOCKET_BUFFER") && err.contains("65536"),
            "{err}"
        );
        let err = with_file(&KEYS, "socket_buffer = 1")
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
            let loaded = with_file(&KEYS, toml).unwrap();
            assert_eq!(loaded.config.socket_buffer, bytes, "{toml}");
        }
        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_SOCKET_BUFFER", "524288"));
        assert_eq!(load(&vars, &[]).unwrap().config.socket_buffer, 524_288);
    }

    #[test]
    fn default_path_is_read_when_present() {
        let loaded = load(&KEYS, &[(DEFAULT_CONFIG_PATH, "region = \"eu-west-1\"")]).unwrap();
        assert_eq!(loaded.config.region, "eu-west-1");
        assert_eq!(
            loaded.sources.file,
            Some(PathBuf::from(DEFAULT_CONFIG_PATH))
        );
    }

    #[test]
    fn default_path_absent_is_fine() {
        let loaded = load(&KEYS, &[]).unwrap();
        assert_eq!(loaded.sources.file, None);
    }

    #[test]
    fn explicit_config_path_wins_over_default_path() {
        let loaded = load(
            &[KEYS[0], KEYS[1], (CONFIG_VAR, FILE)],
            &[
                (FILE, "region = \"eu-west-1\""),
                (DEFAULT_CONFIG_PATH, "region = \"ap-south-1\""),
            ],
        )
        .unwrap();
        assert_eq!(loaded.config.region, "eu-west-1");
        assert_eq!(loaded.sources.file, Some(PathBuf::from(FILE)));
    }

    #[test]
    fn missing_explicit_config_file_is_an_error_naming_the_path() {
        let err = load(&[KEYS[0], KEYS[1], (CONFIG_VAR, "/nope/mucket.toml")], &[]).unwrap_err();
        assert!(matches!(err, ConfigError::ReadFile { .. }), "{err:?}");
        assert!(err.to_string().contains("/nope/mucket.toml"), "{err}");
    }

    #[test]
    fn unknown_key_is_an_error_naming_the_file_and_key() {
        let err = with_file(&KEYS, "region = \"eu-west-1\"\nregoin = \"x\"\n").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains(FILE), "{msg}");
        assert!(msg.contains("regoin"), "{msg}");
    }

    #[test]
    fn bad_value_in_file_names_the_file_and_key() {
        for (toml, key) in [
            ("fsync = \"maybe\"", "fsync"),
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
            ("fsync = 1", "fsync"),
        ] {
            let err = with_file(&KEYS, toml).unwrap_err();
            assert!(
                matches!(&err, ConfigError::InvalidKey { key: k, .. } if *k == key),
                "{toml}: {err:?}"
            );
            let msg = err.to_string();
            assert!(msg.contains(FILE) && msg.contains(key), "{msg}");
        }
    }

    #[test]
    fn bad_file_value_is_an_error_even_when_env_overrides_it() {
        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_REGION", "us-west-2"));
        let err = with_file(&vars, "region = 5").unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidKey { key: "region", .. }),
            "{err:?}"
        );
    }

    #[test]
    fn malformed_file_is_an_error_naming_the_file() {
        let err = with_file(&KEYS, "region = ").unwrap_err();
        assert!(matches!(err, ConfigError::Parse { .. }), "{err:?}");
        assert!(err.to_string().contains(FILE), "{err}");
    }

    #[test]
    fn empty_env_var_falls_through_to_the_file() {
        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_REGION", ""));
        let loaded = with_file(&vars, "region = \"eu-west-1\"").unwrap();
        assert_eq!(loaded.config.region, "eu-west-1");
        assert_eq!(loaded.sources.region, Source::File);
    }

    #[test]
    fn empty_config_var_means_no_explicit_file() {
        let loaded = load(&[KEYS[0], KEYS[1], (CONFIG_VAR, "")], &[]).unwrap();
        assert_eq!(loaded.sources.file, None);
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
        assert_eq!(loaded.sources.root_access_key, Source::File);
        assert_eq!(loaded.sources.root_secret_key, Source::File);
    }

    #[test]
    fn missing_root_key_is_an_error_naming_the_variable() {
        let err = load(&[KEYS[1]], &[]).unwrap_err();
        assert!(err.to_string().contains("MUCKET_ROOT_ACCESS_KEY"), "{err}");
    }

    #[test]
    fn bad_env_values_are_errors_naming_the_variable() {
        for (var, value) in [
            ("MUCKET_FSYNC", "maybe"),
            ("MUCKET_LOG_FORMAT", "yaml"),
            ("MUCKET_API_ADDR", "nowhere"),
            ("MUCKET_REGION", "Us-East-1"),
            ("MUCKET_SOCKET_BUFFER", "-1"),
            ("MUCKET_SOCKET_BUFFER", "1"),
            ("MUCKET_SOCKET_BUFFER", "65535"),
            ("MUCKET_SOCKET_BUFFER", "+1024"),
            ("MUCKET_SOCKET_BUFFER", "1 MiB"),
            ("MUCKET_SOCKET_BUFFER", "4294967296"),
        ] {
            let mut vars = KEYS.to_vec();
            vars.push((var, value));
            let err = load(&vars, &[]).unwrap_err();
            assert!(err.to_string().contains(var), "{err}");
        }
    }

    #[test]
    fn website_settings() {
        let loaded = load(&KEYS, &[]).unwrap();
        assert_eq!(
            loaded.config.website_addr,
            "0.0.0.0:9001".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(loaded.config.website_domain, "s3-website.localhost");
        assert_eq!(loaded.sources.website_addr, Source::Default);
        assert_eq!(loaded.sources.website_domain, Source::Default);

        let mut vars = KEYS.to_vec();
        vars.extend([
            ("MUCKET_WEBSITE_ADDR", "127.0.0.1:1234"),
            ("MUCKET_WEBSITE_DOMAIN", "Sites.Example"),
        ]);
        let loaded = load(&vars, &[]).unwrap();
        assert_eq!(
            loaded.config.website_addr,
            "127.0.0.1:1234".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(loaded.config.website_domain, "sites.example");
        assert_eq!(loaded.sources.website_addr, Source::Env);
        assert_eq!(loaded.sources.website_domain, Source::Env);

        let loaded = with_file(
            &KEYS,
            "website_addr = \"[::1]:9101\"\nwebsite_domain = \"web.example.test\"\n",
        )
        .unwrap();
        assert_eq!(
            loaded.config.website_addr,
            "[::1]:9101".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(loaded.config.website_domain, "web.example.test");
        assert_eq!(loaded.sources.website_addr, Source::File);
        assert_eq!(loaded.sources.website_domain, Source::File);

        for (var, value) in [
            ("MUCKET_WEBSITE_ADDR", "nowhere"),
            ("MUCKET_WEBSITE_ADDR", "9001"),
            ("MUCKET_WEBSITE_DOMAIN", "bad domain"),
            ("MUCKET_WEBSITE_DOMAIN", "web.example:9001"),
            ("MUCKET_WEBSITE_DOMAIN", "a..b"),
        ] {
            let mut vars = KEYS.to_vec();
            vars.push((var, value));
            let err = load(&vars, &[]).unwrap_err();
            assert!(
                matches!(&err, ConfigError::Invalid { var: v, .. } if *v == var),
                "{var}={value}: {err:?}"
            );
            assert!(err.to_string().contains(var), "{err}");
        }
        for vars in [
            &[
                ("MUCKET_API_ADDR", "127.0.0.1:9100"),
                ("MUCKET_WEBSITE_ADDR", "127.0.0.1:9100"),
            ][..],
            &[("MUCKET_API_ADDR", "0.0.0.0:9001")],
        ] {
            let mut all = KEYS.to_vec();
            all.extend_from_slice(vars);
            let err = load(&all, &[]).unwrap_err();
            assert!(matches!(err, ConfigError::SameAddress { .. }), "{err:?}");
            let text = err.to_string();
            assert!(
                text.contains("MUCKET_API_ADDR") && text.contains("MUCKET_WEBSITE_ADDR"),
                "{text}"
            );
        }
        let err = with_file(
            &KEYS,
            "api_addr = \"[::1]:9100\"\nwebsite_addr = \"[::1]:9100\"\n",
        )
        .unwrap_err();
        assert!(matches!(err, ConfigError::SameAddress { .. }), "{err:?}");
        let mut vars = KEYS.to_vec();
        vars.extend([
            ("MUCKET_API_ADDR", "127.0.0.1:0"),
            ("MUCKET_WEBSITE_ADDR", "127.0.0.1:0"),
        ]);
        assert!(load(&vars, &[]).is_ok());
        for (toml, key) in [
            ("website_addr = 9001", "website_addr"),
            ("website_domain = \"bad domain\"", "website_domain"),
            ("website_domain = \"\"", "website_domain"),
        ] {
            let err = with_file(&KEYS, toml).unwrap_err();
            assert!(
                matches!(&err, ConfigError::InvalidKey { key: k, .. } if *k == key),
                "{toml}: {err:?}"
            );
        }
    }

    #[test]
    fn account_id_setting() {
        let loaded = load(&KEYS, &[]).unwrap();
        assert_eq!(loaded.config.account_id, "000000000000");
        assert_eq!(loaded.sources.account_id, Source::Default);

        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_ACCOUNT_ID", "123456789012"));
        let loaded = load(&vars, &[]).unwrap();
        assert_eq!(loaded.config.account_id, "123456789012");
        assert_eq!(loaded.sources.account_id, Source::Env);

        let loaded = with_file(&KEYS, "account_id = \"111122223333\"").unwrap();
        assert_eq!(loaded.config.account_id, "111122223333");
        assert_eq!(loaded.sources.account_id, Source::File);

        for bad in ["12345", "12345678901a", "1234567890123"] {
            let mut vars = KEYS.to_vec();
            vars.push(("MUCKET_ACCOUNT_ID", bad));
            let err = load(&vars, &[]).unwrap_err();
            assert!(
                matches!(
                    err,
                    ConfigError::Invalid {
                        var: "MUCKET_ACCOUNT_ID",
                        ..
                    }
                ),
                "{bad}: {err:?}"
            );
            let err = with_file(&KEYS, &format!("account_id = \"{bad}\"")).unwrap_err();
            assert!(
                matches!(
                    err,
                    ConfigError::InvalidKey {
                        key: "account_id",
                        ..
                    }
                ),
                "{bad}: {err:?}"
            );
        }
        let err = with_file(&KEYS, "account_id = 123456789012").unwrap_err();
        assert!(
            matches!(
                err,
                ConfigError::InvalidKey {
                    key: "account_id",
                    ..
                }
            ),
            "{err:?}"
        );
    }

    #[test]
    fn trust_forwarded_proto_setting() {
        let loaded = load(&KEYS, &[]).unwrap();
        assert!(!loaded.config.trust_forwarded_proto);
        assert_eq!(loaded.sources.trust_forwarded_proto, Source::Default);
        for (value, expected) in [("1", true), ("0", false)] {
            let mut vars = KEYS.to_vec();
            vars.push(("MUCKET_TRUST_FORWARDED_PROTO", value));
            let loaded = load(&vars, &[]).unwrap();
            assert_eq!(loaded.config.trust_forwarded_proto, expected, "{value}");
            assert_eq!(loaded.sources.trust_forwarded_proto, Source::Env);
        }
        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_TRUST_FORWARDED_PROTO", "yes"));
        let err = load(&vars, &[]).unwrap_err();
        assert!(
            matches!(
                err,
                ConfigError::Invalid {
                    var: "MUCKET_TRUST_FORWARDED_PROTO",
                    ..
                }
            ),
            "{err:?}"
        );
        for toml in ["trust_forwarded_proto = true", "trust_forwarded_proto = 1"] {
            let loaded = with_file(&KEYS, toml).unwrap();
            assert!(loaded.config.trust_forwarded_proto, "{toml}");
            assert_eq!(loaded.sources.trust_forwarded_proto, Source::File);
        }
        for toml in ["trust_forwarded_proto = false", "trust_forwarded_proto = 0"] {
            assert!(
                !with_file(&KEYS, toml).unwrap().config.trust_forwarded_proto,
                "{toml}"
            );
        }
        for toml in [
            "trust_forwarded_proto = 2",
            "trust_forwarded_proto = \"yes\"",
        ] {
            let err = with_file(&KEYS, toml).unwrap_err();
            assert!(
                matches!(
                    err,
                    ConfigError::InvalidKey {
                        key: "trust_forwarded_proto",
                        ..
                    }
                ),
                "{toml}: {err:?}"
            );
        }
    }

    #[test]
    fn log_s3s_debug_setting() {
        let loaded = load(&KEYS, &[]).unwrap();
        assert!(!loaded.config.log_s3s_debug);
        assert_eq!(loaded.sources.log_s3s_debug, Source::Default);
        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_LOG_S3S_DEBUG", "1"));
        let loaded = with_file(&vars, "log_s3s_debug = false").unwrap();
        assert!(loaded.config.log_s3s_debug);
        assert_eq!(loaded.sources.log_s3s_debug, Source::Env);
        let loaded = with_file(&KEYS, "log_s3s_debug = true").unwrap();
        assert!(loaded.config.log_s3s_debug);
        assert_eq!(loaded.sources.log_s3s_debug, Source::File);
        for value in ["true", "yes", "2"] {
            let mut vars = KEYS.to_vec();
            vars.push(("MUCKET_LOG_S3S_DEBUG", value));
            let err = load(&vars, &[]).unwrap_err();
            assert!(
                matches!(
                    err,
                    ConfigError::Invalid {
                        var: "MUCKET_LOG_S3S_DEBUG",
                        ..
                    }
                ),
                "{value}: {err:?}"
            );
        }
        let err = with_file(&KEYS, "log_s3s_debug = \"on\"").unwrap_err();
        assert!(
            matches!(
                err,
                ConfigError::InvalidKey {
                    key: "log_s3s_debug",
                    ..
                }
            ),
            "{err:?}"
        );
    }

    #[test]
    fn default_public_access_block_setting() {
        let loaded = load(&KEYS, &[]).unwrap();
        assert!(loaded.config.default_public_access_block);
        assert_eq!(loaded.sources.default_public_access_block, Source::Default);

        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK", "off"));
        let loaded = load(&vars, &[]).unwrap();
        assert!(!loaded.config.default_public_access_block);
        assert_eq!(loaded.sources.default_public_access_block, Source::Env);

        let loaded = with_file(&KEYS, "default_public_access_block = false").unwrap();
        assert!(!loaded.config.default_public_access_block);
        assert_eq!(loaded.sources.default_public_access_block, Source::File);
        let loaded = with_file(&KEYS, "default_public_access_block = \"on\"").unwrap();
        assert!(loaded.config.default_public_access_block);

        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK", "maybe"));
        let err = load(&vars, &[]).unwrap_err();
        assert!(
            matches!(
                err,
                ConfigError::Invalid {
                    var: "MUCKET_DEFAULT_PUBLIC_ACCESS_BLOCK",
                    ..
                }
            ),
            "{err:?}"
        );
        let err = with_file(&KEYS, "default_public_access_block = \"maybe\"").unwrap_err();
        assert!(
            matches!(
                err,
                ConfigError::InvalidKey {
                    key: "default_public_access_block",
                    ..
                }
            ),
            "{err:?}"
        );
    }

    #[test]
    fn bootstrap_setting() {
        let loaded = load(&KEYS, &[]).unwrap();
        assert_eq!(loaded.config.bootstrap, None);
        assert_eq!(loaded.sources.bootstrap, Source::Default);

        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_BOOTSTRAP", "/etc/mucket/bootstrap.toml"));
        let loaded = load(&vars, &[]).unwrap();
        assert_eq!(
            loaded.config.bootstrap,
            Some(PathBuf::from("/etc/mucket/bootstrap.toml"))
        );
        assert_eq!(loaded.sources.bootstrap, Source::Env);

        let loaded = with_file(&KEYS, "bootstrap = \"/srv/boot.toml\"").unwrap();
        assert_eq!(
            loaded.config.bootstrap,
            Some(PathBuf::from("/srv/boot.toml"))
        );
        assert_eq!(loaded.sources.bootstrap, Source::File);

        let mut vars = KEYS.to_vec();
        vars.push(("MUCKET_BOOTSTRAP", ""));
        let loaded = with_file(&vars, "bootstrap = \"/srv/boot.toml\"").unwrap();
        assert_eq!(
            loaded.config.bootstrap,
            Some(PathBuf::from("/srv/boot.toml"))
        );
        assert_eq!(loaded.sources.bootstrap, Source::File);
        let loaded = load(&vars, &[]).unwrap();
        assert_eq!(loaded.config.bootstrap, None);

        let err = with_file(&KEYS, "bootstrap = 1").unwrap_err();
        assert!(
            matches!(
                err,
                ConfigError::InvalidKey {
                    key: "bootstrap",
                    ..
                }
            ),
            "{err:?}"
        );
    }

    #[test]
    fn max_connections_setting() {
        let loaded = load(&KEYS, &[]).unwrap();
        assert_eq!(loaded.config.max_connections, MaxConnections::Auto);
        assert_eq!(loaded.sources.max_connections, Source::Default);

        for (value, expected) in [
            ("auto", MaxConnections::Auto),
            ("7", MaxConnections::Fixed(7)),
            ("65536", MaxConnections::Fixed(65_536)),
        ] {
            let mut vars = KEYS.to_vec();
            vars.push(("MUCKET_MAX_CONNECTIONS", value));
            let loaded = load(&vars, &[]).unwrap();
            assert_eq!(loaded.config.max_connections, expected, "{value}");
            assert_eq!(loaded.sources.max_connections, Source::Env);
        }

        for (toml, expected) in [
            ("max_connections = 300", MaxConnections::Fixed(300)),
            ("max_connections = \"300\"", MaxConnections::Fixed(300)),
            ("max_connections = \"auto\"", MaxConnections::Auto),
        ] {
            let loaded = with_file(&KEYS, toml).unwrap();
            assert_eq!(loaded.config.max_connections, expected, "{toml}");
            assert_eq!(loaded.sources.max_connections, Source::File);
        }

        for value in ["0", "65537", "many", "-1", "Auto"] {
            let mut vars = KEYS.to_vec();
            vars.push(("MUCKET_MAX_CONNECTIONS", value));
            let err = load(&vars, &[]).unwrap_err().to_string();
            assert!(
                err.contains("MUCKET_MAX_CONNECTIONS") && err.contains("1 to 65536"),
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
            let err = with_file(&KEYS, toml).unwrap_err();
            assert!(
                matches!(
                    err,
                    ConfigError::InvalidKey {
                        key: "max_connections",
                        ..
                    }
                ),
                "{toml}: {err:?}"
            );
        }
    }

    #[test]
    fn shipped_container_config_parses() {
        let loaded = with_file(&KEYS, include_str!("../../../docker/mucket.toml")).unwrap();
        assert!(!loaded.config.default_public_access_block);
        assert_eq!(loaded.sources.default_public_access_block, Source::File);
        assert_eq!(loaded.config.account_id, "000000000000");
        assert_eq!(
            loaded.config.website_addr,
            "0.0.0.0:9001".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(loaded.sources.website_addr, Source::File);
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
    fn secret_never_appears_in_debug_or_the_source_report() {
        let secret = "s3cr3t-value";
        let loaded = with_file(
            &[("MUCKET_ROOT_ACCESS_KEY", "ak")],
            &format!("root_secret_key = \"{secret}\""),
        )
        .unwrap();
        let debug = format!("{:?}", loaded.config);
        assert!(!debug.contains(secret), "{debug}");
        assert!(debug.contains("root_access_key: \"ak\""), "{debug}");

        let capture = Capture::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(capture.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || loaded.sources.log());
        let logged = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
        assert!(!logged.contains(secret), "{logged}");
        assert!(!logged.contains("\"ak\""), "{logged}");
        assert!(logged.contains(r#""root_secret_key":"file""#), "{logged}");
        assert!(logged.contains(r#""root_access_key":"env""#), "{logged}");
        assert!(logged.contains(r#""region":"default""#), "{logged}");
        assert!(logged.contains(r#""socket_buffer":"default""#), "{logged}");
        assert!(logged.contains(FILE), "{logged}");
    }
}
