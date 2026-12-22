//! kombu's Redis format: events arrive over pub/sub, and worker replies in a list.

mod envelope;
mod sentinel;

use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::sync::Mutex;
use std::time::Duration;

use base64::{Engine, prelude::BASE64_STANDARD};
use redis::{Client, ClientTlsConfig, Connection, ConnectionAddr, ConnectionInfo};
use redis::{IntoConnectionInfo, RedisConnectionInfo, TlsCertificates};
use serde_json::{Value, json};
use url::Url;

use envelope::Envelope;
use sentinel::Sentinels;

use super::messages::{BadEvents, Inquiry, command, parse_events};
use super::options::{Options, Tls};
use super::{PIDBOX, REPLY_PIDBOX, REPLY_TIMEOUT, Result, nanos, now, unique_id};
use crate::lock;
use crate::metrics::{Event, Queue};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Longer than any reply wait, so only a dead connection hits it.
const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// After this long without events, ping the broker to detect a half-open connection.
const IDLE_PING: Duration = Duration::from_secs(25);

enum Nodes {
    /// Tried in order.
    Direct(Vec<Client>),
    Sentinel(Sentinels),
}

pub struct Redis {
    nodes: Nodes,
    pub key_prefix: String,
    pub fanout_prefix: String,
    pub fanout_patterns: bool,
    pub priority_suffixes: Vec<String>,
    reply_id: String,
    /// Kept open between scrapes.
    scraper: Mutex<Option<Connection>>,
}

impl Redis {
    pub fn new(urls: Vec<Url>, options: Options, tls: Tls) -> Result<Self> {
        let db = urls[0].path().trim_matches('/');
        let db: i64 = match db {
            "" => 0,
            db => db
                .parse()
                .map_err(|_| format!("invalid database '{db}' in broker URL"))?,
        };
        let nodes = if urls[0].scheme() == "sentinel" {
            Nodes::Sentinel(Sentinels::new(&urls, db, &options, tls)?)
        } else {
            let mut clients = Vec::new();
            for mut url in urls {
                url.set_query(None);
                url.set_fragment(None);
                url.set_path(&db.to_string());
                let info = url.as_str().into_connection_info()?;
                let (ConnectionAddr::Tcp(host, port) | ConnectionAddr::TcpTls { host, port, .. }) =
                    info.addr().clone()
                else {
                    return Err("only TCP connections are supported".into());
                };
                let settings = info.redis_settings().clone();
                clients.push(client((host, port), settings, tls.enabled.then_some(&tls))?);
            }
            Nodes::Direct(clients)
        };

        let separator = options.text("sep").unwrap_or_else(|| "\x06\x16".into());
        let priority_suffixes = match options.get("priority_steps") {
            Some(Value::Array(steps)) if !steps.is_empty() => steps,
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
            nodes,
            key_prefix: options.text("global_keyprefix").unwrap_or_default(),
            fanout_prefix: match options.get("fanout_prefix") {
                Some(Value::Bool(false)) => String::new(),
                Some(Value::String(s)) => s.replace("{db}", &db.to_string()),
                _ => format!("/{db}."),
            },
            fanout_patterns: options.get("fanout_patterns") != Some(Value::Bool(false)),
            priority_suffixes,
            reply_id: unique_id(),
            scraper: Mutex::new(None),
        })
    }

    fn connect(&self) -> Result<Connection> {
        let connection = match &self.nodes {
            Nodes::Sentinel(sentinels) => sentinels
                .master()?
                .get_connection_with_timeout(CONNECT_TIMEOUT)?,
            Nodes::Direct(clients) => {
                let mut result = clients[0].get_connection_with_timeout(CONNECT_TIMEOUT);
                for client in &clients[1..] {
                    if result.is_ok() {
                        break;
                    }
                    result = client.get_connection_with_timeout(CONNECT_TIMEOUT);
                }
                result?
            }
        };
        connection.set_read_timeout(Some(READ_TIMEOUT))?;
        connection.set_write_timeout(Some(READ_TIMEOUT))?;
        Ok(connection)
    }

    pub fn ping(&self) -> Result<()> {
        Ok(redis::cmd("PING").exec(&mut self.connect()?)?)
    }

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
        crate::info!("Listening for events");

        // Ask every worker for a heartbeat now, so we don't start with an empty page.
        self.broadcast(&mut self.connect()?, "heartbeat", None)?;

        let mut bad_events = BadEvents::default();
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
            let result =
                Envelope::open(message.get_payload_bytes()).and_then(|(envelope, body)| {
                    handle(&parse_events(envelope.content_type.as_deref(), &body)?);
                    Ok(())
                });
            if let Err(e) = result {
                bad_events.log(e);
            }
        }
    }

    pub fn inspect(&self, known: &BTreeSet<String>) -> Result<BTreeMap<String, Queue>> {
        let mut scraper = lock(&self.scraper);
        if let Some(mut connection) = scraper.take() {
            match self.inspect_with(&mut connection, known) {
                Ok(queues) => {
                    *scraper = Some(connection);
                    return Ok(queues);
                }
                // The broker may have restarted since the last scrape.
                Err(e) => crate::debug!("Reconnecting for the scrape: {e}"),
            }
        }
        let mut connection = self.connect()?;
        let queues = self.inspect_with(&mut connection, known)?;
        *scraper = Some(connection);
        Ok(queues)
    }

    fn inspect_with(
        &self,
        connection: &mut Connection,
        known: &BTreeSet<String>,
    ) -> Result<BTreeMap<String, Queue>> {
        let mut queues = self.ask_workers(connection)?.tally(known);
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

    fn ask_workers(&self, connection: &mut Connection) -> Result<Inquiry> {
        let id = &self.reply_id;
        let reply_queue = format!("{}{id}.{REPLY_PIDBOX}", self.key_prefix);
        // kombu stores a queue binding as `routing_key SEP pattern SEP queue`.
        let binding = format!("{id}\x06\x16\x06\x16{id}.{REPLY_PIDBOX}");
        let bindings = format!("{}_kombu.binding.{REPLY_PIDBOX}", self.key_prefix);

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
        let inquiry = result?;
        cleanup?;
        Ok(inquiry)
    }

    fn collect_replies(&self, connection: &mut Connection, reply_queue: &str) -> Result<Inquiry> {
        let mut inquiry = Inquiry::new();
        // PUBLISH returns how many workers got the command, so once that many replied
        // there is no need to sit out the timeout.
        let mut missing = 0;
        for (method, ticket) in inquiry.questions() {
            missing += self.broadcast(connection, method, Some(ticket))?;
        }
        while missing > 0 {
            let reply: Option<(String, Vec<u8>)> = redis::cmd("BRPOP")
                .arg(reply_queue)
                .arg(REPLY_TIMEOUT)
                .query(connection)?;
            let Some((_, raw)) = reply else {
                crate::debug!("{missing} worker replies missing after {REPLY_TIMEOUT}s");
                break;
            };
            let (envelope, body) = Envelope::open(&raw)?;
            if inquiry.answer(envelope.headers.ticket.as_deref(), &body)? {
                missing -= 1;
            }
        }
        Ok(inquiry)
    }

    /// Send a remote control command to every worker. Returns how many received it.
    fn broadcast(
        &self,
        connection: &mut Connection,
        method: &str,
        ticket: Option<&str>,
    ) -> Result<usize> {
        let expires = ticket.map_or(0.0, |_| now() + REPLY_TIMEOUT as f64);
        let body = command(method, ticket.map(|t| (self.reply_id.as_str(), t)));
        let message = json!({
            "body": BASE64_STANDARD.encode(body),
            "content-encoding": "utf-8",
            "content-type": "application/json",
            "headers": {"clock": 1, "expires": expires},
            "properties": {
                "body_encoding": "base64",
                "delivery_info": {"exchange": PIDBOX, "routing_key": ""},
                "delivery_mode": 1,
                "delivery_tag": format!("{:x}", nanos()),
                "priority": 0,
            },
        });
        Ok(redis::cmd("PUBLISH")
            .arg(format!("{}{}{PIDBOX}", self.key_prefix, self.fanout_prefix))
            .arg(message.to_string())
            .query(connection)?)
    }
}

fn client(
    (host, port): (String, u16),
    settings: RedisConnectionInfo,
    tls: Option<&Tls>,
) -> Result<Client> {
    let Some(tls) = tls else {
        return Ok(Client::open(info(
            ConnectionAddr::Tcp(host, port),
            settings,
        )?)?);
    };
    let mut address = ConnectionAddr::TcpTls {
        host,
        port,
        insecure: !tls.verify,
        tls_params: None,
    };
    if !tls.verify_hostname {
        address.set_danger_accept_invalid_hostnames(true);
    }
    let certificates = TlsCertificates {
        client_tls: tls
            .client
            .clone()
            .map(|(client_cert, client_key)| ClientTlsConfig {
                client_cert,
                client_key,
            }),
        root_cert: tls.ca.clone(),
    };
    Ok(Client::build_with_tls(
        info(address, settings)?,
        certificates,
    )?)
}

fn info(address: ConnectionAddr, settings: RedisConnectionInfo) -> Result<ConnectionInfo> {
    Ok(address.into_connection_info()?.set_redis_settings(settings))
}

fn interrupted(error: &redis::RedisError) -> bool {
    type Shared = std::sync::Arc<dyn std::error::Error + Send + Sync>;
    std::error::Error::source(error)
        .and_then(|e| e.downcast_ref::<Shared>())
        .and_then(|e| e.downcast_ref::<std::io::Error>())
        .is_some_and(|e| e.kind() == ErrorKind::Interrupted)
}
