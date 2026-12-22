//! Celery's Redis wire format, as spoken by kombu: events arrive over pub/sub, and
//! workers are inspected by broadcasting a command and collecting replies from a list.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::io::ErrorKind;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::{Engine, prelude::BASE64_STANDARD};
use redis::{Client, ClientTlsConfig, Connection, IntoConnectionInfo, TlsCertificates};
use serde::Deserialize;
use serde_json::{Value, json};
use url::Url;

use crate::metrics::{Event, Queue};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Longer than any reply wait, so only a dead connection hits it.
const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// After this long without events, ping the broker to detect a half-open connection.
const IDLE_PING: Duration = Duration::from_secs(25);
/// How long to wait for the next worker reply, in seconds. Same as Celery's default.
const REPLY_TIMEOUT: usize = 1;

pub struct Broker {
    client: Client,
    /// Safe to log.
    pub uri: String,
    key_prefix: String,
    fanout_prefix: String,
    fanout_patterns: bool,
    priority_suffixes: Vec<String>,
    /// Identifies this process as the receiver of worker replies.
    reply_id: String,
}

impl Broker {
    pub fn new(
        broker_url: &str,
        transport_options: &HashMap<String, String>,
        ssl_options: &HashMap<String, String>,
    ) -> Result<Self> {
        // Never echo the URL in an error, it can hold a password.
        let mut url = Url::parse(broker_url).map_err(|e| format!("invalid broker URL: {e}"))?;
        if !matches!(url.scheme(), "redis" | "rediss") {
            return Err(format!(
                "unsupported broker '{}://', only redis:// and rediss:// work so far",
                url.scheme()
            )
            .into());
        }

        // Accept both spellings that Celery users have: `ssl_ca_certs` and `ca_certs`.
        let ssl: HashMap<String, String> = url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .filter(|(k, _)| k.starts_with("ssl_"))
            .chain(ssl_options.clone())
            .map(|(k, v)| (k.trim_start_matches("ssl_").to_owned(), v))
            .collect();
        url.set_query(None);
        url.set_fragment(None);
        if !ssl.is_empty() {
            url.set_scheme("rediss").expect("both are non-special");
        }
        let db = url.path().trim_matches('/').to_owned();
        let db: i64 = match db.as_str() {
            "" => 0,
            db => db
                .parse()
                .map_err(|_| format!("invalid database '{db}' in broker URL"))?,
        };
        url.set_path(&db.to_string());

        let mut uri = url.clone();
        if uri.password().is_some() {
            let _ = uri.set_password(Some("**"));
        }

        let read = |key: &str| -> Result<Option<Vec<u8>>> {
            ssl.get(key)
                .map(|path| std::fs::read(path).map_err(|e| format!("{key} {path}: {e}").into()))
                .transpose()
        };
        let verify = !ssl.get("cert_reqs").is_some_and(|v| {
            matches!(
                v.to_ascii_lowercase().trim_start_matches("ssl."),
                "none" | "cert_none" | "0"
            )
        });
        if !verify {
            url.set_fragment(Some("insecure"));
        }
        let info = url.as_str().into_connection_info()?;
        let client = if url.scheme() == "rediss" {
            // rustls panics on first use without this. Err only means it is already set.
            // Deprecated for lacking post-quantum key exchange, but unlike aws-lc-rs it
            // builds statically without CMake.
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
            let client_tls = match (read("certfile")?, read("keyfile")?) {
                (Some(client_cert), Some(client_key)) => Some(ClientTlsConfig {
                    client_cert,
                    client_key,
                }),
                (None, None) => None,
                _ => return Err("certfile and keyfile must be set together".into()),
            };
            let mut addr = info.addr().clone();
            if ssl
                .get("check_hostname")
                .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "false" | "0"))
            {
                addr.set_danger_accept_invalid_hostnames(true);
            }
            Client::build_with_tls(
                info.set_addr(addr),
                TlsCertificates {
                    client_tls,
                    root_cert: read("ca_certs")?,
                },
            )?
        } else {
            Client::open(info)?
        };

        let option = |key: &str| {
            transport_options.get(key).map(|raw| {
                serde_json::from_str(raw).unwrap_or_else(|_| {
                    // Python spellings reach us through shell scripts and env files.
                    match raw.as_str() {
                        "True" => Value::Bool(true),
                        "False" => Value::Bool(false),
                        _ => Value::String(raw.clone()),
                    }
                })
            })
        };
        let text = |key: &str| {
            option(key).map(|v| match v {
                Value::String(s) => s,
                other => other.to_string(),
            })
        };
        let separator = text("sep").unwrap_or_else(|| "\x06\x16".into());
        let priority_suffixes = match option("priority_steps") {
            Some(Value::Array(steps)) => steps,
            Some(_) => return Err("priority_steps must be a JSON list, e.g. [0,3,6,9]".into()),
            None => vec![json!(0), json!(3), json!(6), json!(9)],
        }
        .iter()
        .map(|step| match step.as_i64() {
            Some(0) => String::new(),
            _ => format!("{separator}{step}"),
        })
        .collect();

        Ok(Self {
            client,
            uri: uri.to_string(),
            key_prefix: text("global_keyprefix").unwrap_or_default(),
            fanout_prefix: match option("fanout_prefix") {
                Some(Value::Bool(false)) => String::new(),
                Some(Value::String(s)) => s.replace("{db}", &db.to_string()),
                _ => format!("/{db}."),
            },
            fanout_patterns: option("fanout_patterns") != Some(Value::Bool(false)),
            priority_suffixes,
            reply_id: format!("celery-stalk-{:x}-{:x}", std::process::id(), nanos()),
        })
    }

    pub fn connect(&self) -> Result<Connection> {
        let connection = self.client.get_connection_with_timeout(CONNECT_TIMEOUT)?;
        connection.set_read_timeout(Some(READ_TIMEOUT))?;
        connection.set_write_timeout(Some(READ_TIMEOUT))?;
        Ok(connection)
    }

    pub fn ping(&self) -> Result<()> {
        Ok(redis::cmd("PING").exec(&mut self.connect()?)?)
    }

    /// Feed batches of events to `handle` until the connection breaks.
    pub fn consume(&self, mut handle: impl FnMut(&[Event])) -> Result<()> {
        let mut connection = self.connect()?;
        let topic = format!("{}{}celeryev", self.key_prefix, self.fanout_prefix);
        let mut pubsub = connection.as_pubsub();
        if self.fanout_patterns {
            pubsub.psubscribe(format!("{topic}/*"))?;
        } else {
            pubsub.subscribe(topic)?;
        }
        pubsub.set_read_timeout(Some(IDLE_PING))?;
        crate::info!("Listening for events on {}", self.uri);

        // Ask every worker for a heartbeat now, so we don't start with an empty page.
        self.broadcast(&mut self.connect()?, "heartbeat", None)?;

        let mut warned = false;
        loop {
            let message = match pubsub.get_message() {
                Ok(message) => message,
                Err(e) if e.is_timeout() => {
                    pubsub.ping::<redis::Value>()?;
                    continue;
                }
                // Being paused and resumed (SIGSTOP, a debugger) interrupts the read.
                Err(e) if interrupted(&e) => continue,
                Err(e) => return Err(e.into()),
            };
            if let Err(e) = decode(message.get_payload_bytes(), |body| {
                handle(&parse_events(body)?);
                Ok(())
            }) {
                if !warned {
                    crate::warn!("Skipping events that can't be decoded: {e}");
                    warned = true;
                }
                crate::debug!("Can't decode event: {e}");
            }
        }
    }

    /// Ask the workers what they consume, then measure those queues plus `known` ones.
    pub fn inspect(
        &self,
        connection: &mut Connection,
        known: impl Iterator<Item = String>,
    ) -> Result<BTreeMap<String, Queue>> {
        let (stats, active_queues) = self.ask_workers(connection)?;
        let mut queues: BTreeMap<String, Queue> = known.map(|q| (q, Queue::default())).collect();
        for (worker, consumed) in &active_queues {
            let processes = stats
                .get(worker)
                .and_then(|s| s["pool"]["processes"].as_array())
                .map_or(0, Vec::len) as u64;
            for name in consumed
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|q| q["name"].as_str())
            {
                let queue = queues.entry(name.to_owned()).or_default();
                queue.workers += 1;
                queue.processes += processes;
            }
        }

        if !queues.is_empty() {
            let mut pipe = redis::pipe();
            for name in queues.keys() {
                for suffix in &self.priority_suffixes {
                    pipe.cmd("LLEN")
                        .arg(format!("{}{name}{suffix}", self.key_prefix));
                }
            }
            let lengths: Vec<u64> = pipe.query(connection)?;
            for (queue, lengths) in queues
                .values_mut()
                .zip(lengths.chunks(self.priority_suffixes.len()))
            {
                queue.length = lengths.iter().sum();
            }
        }
        Ok(queues)
    }

    /// `(stats, active_queues)`, each keyed by worker name.
    fn ask_workers(
        &self,
        connection: &mut Connection,
    ) -> Result<(BTreeMap<String, Value>, BTreeMap<String, Value>)> {
        let reply_queue = format!("{}{}.reply.celery.pidbox", self.key_prefix, self.reply_id);
        // kombu stores a queue binding as `routing_key SEP pattern SEP queue`.
        let binding = format!(
            "{id}\x06\x16\x06\x16{id}.reply.celery.pidbox",
            id = self.reply_id
        );
        let bindings = format!("{}_kombu.binding.reply.celery.pidbox", self.key_prefix);

        redis::pipe()
            .cmd("DEL")
            .arg(&reply_queue)
            .cmd("SADD")
            .arg(&bindings)
            .arg(&binding)
            .exec(connection)?;

        let result = self.collect_replies(connection, &reply_queue);

        // Unbind even after a failure: workers would keep pushing to a list nobody reads.
        let cleanup = redis::pipe()
            .cmd("SREM")
            .arg(&bindings)
            .arg(&binding)
            .cmd("DEL")
            .arg(&reply_queue)
            .exec(connection);
        let replies = result?;
        cleanup?;
        Ok(replies)
    }

    fn collect_replies(
        &self,
        connection: &mut Connection,
        reply_queue: &str,
    ) -> Result<(BTreeMap<String, Value>, BTreeMap<String, Value>)> {
        let ticket = format!("{:x}", nanos());
        let (stats_ticket, queues_ticket) = (format!("{ticket}-s"), format!("{ticket}-q"));
        // PUBLISH returns how many workers got the command, so once that many replied
        // there is no need to sit out the timeout.
        let mut missing = self.broadcast(connection, "stats", Some(&stats_ticket))?
            + self.broadcast(connection, "active_queues", Some(&queues_ticket))?;

        let (mut stats, mut queues) = (BTreeMap::new(), BTreeMap::new());
        while missing > 0 {
            let reply: Option<(String, Vec<u8>)> = redis::cmd("BRPOP")
                .arg(reply_queue)
                .arg(REPLY_TIMEOUT)
                .query(connection)?;
            let Some((_, raw)) = reply else {
                crate::debug!("{missing} worker replies missing after {REPLY_TIMEOUT}s");
                break;
            };
            let envelope: Envelope = serde_json::from_slice(&raw)?;
            let target = match envelope.headers.ticket.as_deref() {
                Some(t) if t == stats_ticket => &mut stats,
                Some(t) if t == queues_ticket => &mut queues,
                _ => continue, // A late answer to an earlier scrape.
            };
            missing -= 1;
            decode(&raw, |body| {
                target.append(&mut serde_json::from_slice(body)?);
                Ok(())
            })?;
        }
        Ok((stats, queues))
    }

    /// Send a remote control command to every worker. Returns how many received it.
    fn broadcast(
        &self,
        connection: &mut Connection,
        method: &str,
        ticket: Option<&str>,
    ) -> Result<usize> {
        let mut body = json!({
            "method": method, "arguments": {}, "destination": null, "pattern": null, "matcher": null,
        });
        let mut expires = 0.0;
        if let Some(ticket) = ticket {
            body["ticket"] = json!(ticket);
            body["reply_to"] =
                json!({"exchange": "reply.celery.pidbox", "routing_key": self.reply_id});
            expires = now() + REPLY_TIMEOUT as f64;
        }
        let message = json!({
            "body": BASE64_STANDARD.encode(body.to_string()),
            "content-encoding": "utf-8",
            "content-type": "application/json",
            "headers": {"clock": 1, "expires": expires},
            "properties": {
                "body_encoding": "base64",
                "delivery_info": {"exchange": "celery.pidbox", "routing_key": ""},
                "delivery_mode": 1,
                "delivery_tag": format!("{:x}", nanos()),
                "priority": 0,
            },
        });
        Ok(redis::cmd("PUBLISH")
            .arg(format!(
                "{}{}celery.pidbox",
                self.key_prefix, self.fanout_prefix
            ))
            .arg(message.to_string())
            .query(connection)?)
    }
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    body: Cow<'a, str>,
    #[serde(default, rename = "content-type")]
    content_type: Option<Cow<'a, str>>,
    #[serde(default)]
    headers: Headers,
    #[serde(default)]
    properties: Properties,
}

#[derive(Deserialize, Default)]
struct Headers {
    ticket: Option<String>,
}

#[derive(Deserialize, Default)]
struct Properties {
    body_encoding: Option<String>,
}

fn decode(raw: &[u8], use_body: impl FnOnce(&[u8]) -> Result<()>) -> Result<()> {
    let envelope: Envelope = serde_json::from_slice(raw)?;
    match envelope.content_type.as_deref() {
        None | Some("application/json") => {}
        Some(other) => return Err(format!("content type {other} is not supported").into()),
    }
    if envelope.properties.body_encoding.as_deref() == Some("base64") {
        use_body(&BASE64_STANDARD.decode(&*envelope.body)?)
    } else {
        use_body(envelope.body.as_bytes())
    }
}

fn interrupted(error: &redis::RedisError) -> bool {
    type Shared = std::sync::Arc<dyn std::error::Error + Send + Sync>;
    std::error::Error::source(error)
        .and_then(|e| e.downcast_ref::<Shared>())
        .and_then(|e| e.downcast_ref::<std::io::Error>())
        .is_some_and(|e| e.kind() == ErrorKind::Interrupted)
}

/// Workers batch task events into a list. Everything else is a single object.
fn parse_events(body: &[u8]) -> Result<Vec<Event<'_>>> {
    Ok(if body.first() == Some(&b'[') {
        serde_json::from_slice(body)?
    } else {
        vec![serde_json::from_slice(body)?]
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn broker(url: &str, options: &[(&str, &str)]) -> Result<Broker> {
        Broker::new(url, &map(options), &map(&[]))
    }

    #[test]
    fn urls() {
        for (url, uri) in [
            ("redis://localhost", "redis://localhost/0"),
            ("redis://localhost:6379//", "redis://localhost:6379/0"),
            ("redis://:s3cret@h:1/2", "redis://:**@h:1/2"),
            ("redis://me:s%40cret@h/2", "redis://me:**@h/2"),
            ("rediss://h/1?ssl_cert_reqs=CERT_NONE", "rediss://h/1"),
        ] {
            assert_eq!(broker(url, &[]).unwrap().uri, uri);
        }
    }

    #[test]
    fn bad_urls_fail_without_leaking_the_password() {
        for url in [
            "amqp://u:s3cret@h",
            "redis://u:s3cret@h/abc",
            "u:s3cret@h",
            "redis://u:s3cret@h:99999/0",
        ] {
            let error = broker(url, &[]).err().expect(url).to_string();
            assert!(!error.contains("s3cret"), "{error}");
        }
    }

    #[test]
    fn transport_options() {
        let b = broker("redis://h/3", &[]).unwrap();
        assert_eq!(b.fanout_prefix, "/3.");
        assert_eq!(
            b.priority_suffixes,
            ["", "\x06\x163", "\x06\x166", "\x06\x169"]
        );

        let b = broker(
            "redis://h/3",
            &[
                ("fanout_prefix", "False"),
                ("fanout_patterns", "false"),
                ("global_keyprefix", "app:"),
                ("priority_steps", "[0,1]"),
                ("sep", ":"),
                ("visibility_timeout", "18000"),
            ],
        )
        .unwrap();
        assert_eq!((&*b.fanout_prefix, &*b.key_prefix), ("", "app:"));
        assert!(!b.fanout_patterns);
        assert_eq!(b.priority_suffixes, ["", ":1"]);
        assert!(broker("redis://h", &[("priority_steps", "3")]).is_err());
    }

    #[test]
    fn decodes_single_and_batched_events() {
        let count = |body: &str, encoding: &str| {
            let body = match encoding {
                "base64" => BASE64_STANDARD.encode(body),
                _ => body.to_owned(),
            };
            let raw = json!({
                "body": body, "content-type": "application/json",
                "properties": {"body_encoding": encoding},
            })
            .to_string();
            let mut n = 0;
            decode(raw.as_bytes(), |b| {
                n = parse_events(b)?.len();
                Ok(())
            })
            .map(|_| n)
        };
        assert_eq!(count(r#"{"type":"worker-online"}"#, "base64").unwrap(), 1);
        assert_eq!(
            count(r#"[{"type":"a"},{"type":"b"}]"#, "base64").unwrap(),
            2
        );
        assert_eq!(count(r#"{"type":"caf\u00e9 \"x\""}"#, "utf-8").unwrap(), 1);
        assert!(count("not json", "base64").is_err());
        assert!(
            decode(
                br#"{"body":"","content-type":"application/x-python-serialize"}"#,
                |_| Ok(())
            )
            .is_err()
        );
    }
}
