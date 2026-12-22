//! What every broker has in common: options, Celery's messages, and picking a transport.

mod amqp;
mod messages;
mod options;
mod redis;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};

use url::Url;

use crate::metrics::{Event, Queue};
use options::{Options, Tls};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// How long to wait for the next worker reply, in seconds. Same as Celery's default.
const REPLY_TIMEOUT: u64 = 1;

const PIDBOX: &str = "celery.pidbox";
const REPLY_PIDBOX: &str = "reply.celery.pidbox";

pub struct Broker {
    /// Safe to log.
    pub uri: String,
    transport: Transport,
}

#[allow(clippy::large_enum_variant)] // There is only ever one.
enum Transport {
    Redis(redis::Redis),
    Amqp(amqp::Amqp),
}

impl Broker {
    /// `broker_url` may list several nodes separated by `;`, like in Celery.
    pub fn new(
        broker_url: &str,
        transport_options: &HashMap<String, String>,
        ssl_options: &HashMap<String, String>,
    ) -> Result<Self> {
        // Never echo a URL in an error, it can hold a password.
        let urls = broker_url
            .split(';')
            .map(|url| Url::parse(url.trim()))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| format!("invalid broker URL: {e}"))?;
        let scheme = urls[0].scheme().to_owned();
        if urls.iter().any(|url| url.scheme() != scheme) {
            return Err("all broker URLs must have the same scheme".into());
        }
        if urls
            .iter()
            .any(|url| url.host_str().is_none_or(str::is_empty))
        {
            return Err("broker URL has no host".into());
        }
        let uri = urls.iter().map(masked).collect::<Vec<_>>().join(";");
        let options = Options(transport_options);
        let tls = Tls::new(&urls[0], ssl_options)?;
        let transport = match scheme.as_str() {
            "redis" | "rediss" | "sentinel" => {
                Transport::Redis(redis::Redis::new(urls, options, tls)?)
            }
            "amqp" | "amqps" | "pyamqp" => Transport::Amqp(amqp::Amqp::new(urls, tls)?),
            other => {
                return Err(format!(
                    "unsupported broker '{other}://', use redis, rediss, sentinel, amqp or amqps"
                )
                .into());
            }
        };
        Ok(Self { uri, transport })
    }

    pub fn ping(&self) -> Result<()> {
        match &self.transport {
            Transport::Redis(t) => t.ping(),
            Transport::Amqp(t) => t.ping(),
        }
    }

    /// Feed batches of events to `handle` until the connection breaks.
    pub fn consume(&self, handle: impl FnMut(&[Event])) -> Result<()> {
        match &self.transport {
            Transport::Redis(t) => t.consume(handle),
            Transport::Amqp(t) => t.consume(handle),
        }
    }

    /// Ask the workers what they consume, then measure those queues plus `known` ones.
    /// `nodes` are the workers that should answer, as far as we know.
    pub fn inspect(
        &self,
        known: &BTreeSet<String>,
        nodes: BTreeSet<String>,
    ) -> Result<BTreeMap<String, Queue>> {
        match &self.transport {
            Transport::Redis(t) => t.inspect(known),
            Transport::Amqp(t) => t.inspect(known, nodes),
        }
    }
}

fn masked(url: &Url) -> String {
    let mut url = url.clone();
    if url.password().is_some() {
        let _ = url.set_password(Some("**"));
    }
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

/// Identifies this process as the receiver of worker replies.
fn unique_id() -> String {
    format!("celery-stalk-{:x}-{:x}", std::process::id(), nanos())
}

fn nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

pub fn now() -> f64 {
    nanos() as f64 / 1e9
}
