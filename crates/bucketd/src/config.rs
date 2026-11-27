use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;

const ROOT_ACCESS_KEY: &str = "BUCKETD_ROOT_ACCESS_KEY";
const ROOT_SECRET_KEY: &str = "BUCKETD_ROOT_SECRET_KEY";
const DATA_DIR: &str = "BUCKETD_DATA_DIR";
const REGION: &str = "BUCKETD_REGION";
const DOMAIN: &str = "BUCKETD_DOMAIN";
const API_ADDR: &str = "BUCKETD_API_ADDR";
const FSYNC: &str = "BUCKETD_FSYNC";

#[derive(Clone)]
pub struct Config {
    pub root_access_key: String,
    pub root_secret_key: String,
    pub data_dir: PathBuf,
    pub region: String,
    pub domain: Option<String>,
    pub api_addr: SocketAddr,
    pub fsync: bool,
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
            .field("fsync", &self.fsync)
            .finish()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{0} must be set")]
    Missing(&'static str),
    #[error("{var}={value:?} is invalid: expected {expected}")]
    Invalid {
        var: &'static str,
        value: String,
        expected: &'static str,
    },
}

impl Config {
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Config, ConfigError> {
        let get = |var: &str| get(var).filter(|v| !v.is_empty());
        let required = |var: &'static str| get(var).ok_or(ConfigError::Missing(var));

        let api_addr = match get(API_ADDR) {
            None => SocketAddr::from(([0, 0, 0, 0], 9000)),
            Some(value) => value.parse().map_err(|_| ConfigError::Invalid {
                var: API_ADDR,
                value,
                expected: "an ip:port socket address",
            })?,
        };
        let fsync = match get(FSYNC).as_deref() {
            None | Some("on") => true,
            Some("off") => false,
            Some(other) => {
                return Err(ConfigError::Invalid {
                    var: FSYNC,
                    value: other.to_owned(),
                    expected: "on or off",
                });
            }
        };

        Ok(Config {
            root_access_key: required(ROOT_ACCESS_KEY)?,
            root_secret_key: required(ROOT_SECRET_KEY)?,
            data_dir: get(DATA_DIR).map_or_else(|| PathBuf::from("/data"), PathBuf::from),
            region: get(REGION).unwrap_or_else(|| "us-east-1".to_owned()),
            domain: get(DOMAIN),
            api_addr,
            fsync,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn env(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |k| map.get(k).cloned()
    }

    const KEYS: [(&str, &str); 2] = [(ROOT_ACCESS_KEY, "ak"), (ROOT_SECRET_KEY, "sk")];

    #[test]
    fn defaults() {
        let c = Config::from_env(env(&KEYS)).unwrap();
        assert_eq!(c.root_access_key, "ak");
        assert_eq!(c.root_secret_key, "sk");
        assert_eq!(c.data_dir, PathBuf::from("/data"));
        assert_eq!(c.region, "us-east-1");
        assert_eq!(c.api_addr, "0.0.0.0:9000".parse::<SocketAddr>().unwrap());
        assert!(c.fsync);
        assert_eq!(c.domain, None);
    }

    #[test]
    fn missing_root_key_is_an_error_naming_the_variable() {
        let err = Config::from_env(env(&[(ROOT_SECRET_KEY, "sk")])).unwrap_err();
        assert!(err.to_string().contains("BUCKETD_ROOT_ACCESS_KEY"), "{err}");
    }

    #[test]
    fn debug_output_redacts_the_secret_key() {
        let mut vars = KEYS.to_vec();
        vars.push((ROOT_SECRET_KEY, "s3cr3t-value"));
        let config = Config::from_env(env(&vars)).unwrap();
        let debug = format!("{config:?}");
        assert!(!debug.contains("s3cr3t-value"), "{debug}");
        assert!(debug.contains("root_access_key: \"ak\""), "{debug}");
    }

    #[test]
    fn bad_fsync_value_is_an_error() {
        let mut vars = KEYS.to_vec();
        vars.push((FSYNC, "maybe"));
        let err = Config::from_env(env(&vars)).unwrap_err();
        assert!(err.to_string().contains("BUCKETD_FSYNC"), "{err}");
    }
}
