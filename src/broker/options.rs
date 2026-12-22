//! Transport and TLS options, in Celery's spelling.

use std::collections::HashMap;

use serde_json::Value;
use url::Url;

use super::Result;

/// Celery's `broker_transport_options`, as given on the command line.
pub struct Options<'a>(pub &'a HashMap<String, String>);

impl Options<'_> {
    pub fn get(&self, key: &str) -> Option<Value> {
        let raw = self.0.get(key)?;
        Some(
            serde_json::from_str(raw).unwrap_or_else(|_| match raw.as_str() {
                // Python spellings reach us through shell scripts and env files.
                "True" => Value::Bool(true),
                "False" => Value::Bool(false),
                _ => Value::String(raw.clone()),
            }),
        )
    }

    pub fn text(&self, key: &str) -> Option<String> {
        self.get(key).map(|value| match value {
            Value::String(s) => s,
            other => other.to_string(),
        })
    }
}

pub struct Tls {
    pub enabled: bool,
    pub verify: bool,
    pub verify_hostname: bool,
    pub ca: Option<Vec<u8>>,
    /// Certificate and key, both PEM.
    pub client: Option<(Vec<u8>, Vec<u8>)>,
}

impl Tls {
    pub fn new(url: &Url, options: &HashMap<String, String>) -> Result<Self> {
        // Celery users have both spellings: `ssl_ca_certs` and `ca_certs`.
        let options: HashMap<String, String> = url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .filter(|(k, _)| k.starts_with("ssl_"))
            .chain(options.clone())
            .map(|(k, v)| (k.trim_start_matches("ssl_").to_owned(), v))
            .collect();
        let off = |key: &str, values: &[&str]| {
            options.get(key).is_some_and(|value| {
                let value = value.to_ascii_lowercase();
                values.contains(&value.trim_start_matches("ssl."))
            })
        };
        let read = |key: &str| -> Result<Option<Vec<u8>>> {
            let Some(path) = options.get(key) else {
                return Ok(None);
            };
            let content = std::fs::read(path).map_err(|e| format!("{key} {path}: {e}"))?;
            Ok(Some(content))
        };
        let client = match (read("certfile")?, read("keyfile")?) {
            (Some(cert), Some(key)) => Some((cert, key)),
            (None, None) => None,
            _ => return Err("certfile and keyfile must be set together".into()),
        };
        let enabled = matches!(url.scheme(), "rediss" | "amqps") || !options.is_empty();
        if enabled {
            // rustls panics on first use without this. Err only means it is already set.
            // Deprecated for lacking post-quantum key exchange, but unlike aws-lc-rs it
            // builds statically without CMake.
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
        }
        Ok(Self {
            enabled,
            verify: !off("cert_reqs", &["none", "cert_none", "0"]),
            verify_hostname: !off("check_hostname", &["false", "0"]),
            ca: read("ca_certs")?,
            client,
        })
    }
}
