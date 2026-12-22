//! Celery over RabbitMQ: events come from a topic exchange, worker replies from a queue.

mod scraper;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use futures_lite::StreamExt;
use lapin::options::{BasicConsumeOptions, BasicPublishOptions, ExchangeDeclareOptions};
use lapin::options::{QueueBindOptions, QueueDeclareOptions};
use lapin::tcp::{OwnedIdentity, OwnedTLSConfig};
use lapin::types::{AMQPValue, FieldTable};
use lapin::uri::AMQPUri;
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties, Consumer, ExchangeKind};
use tokio::time::timeout;
use url::Url;

use scraper::Scraper;

use super::messages::{BadEvents, command, parse_events};
use super::options::Tls;
use super::{PIDBOX, REPLY_TIMEOUT, Result, now, unique_id};
use crate::lock;
use crate::metrics::{Event, Queue};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// For everything but waiting on workers. Only a stuck broker hits it.
const BROKER_TIMEOUT: Duration = Duration::from_secs(10);
/// Seconds. A dead connection is noticed after about two of these.
const HEARTBEAT: u16 = 20;
const EVENTS: &str = "celeryev";

pub struct Amqp {
    runtime: tokio::runtime::Runtime,
    /// Tried in order.
    nodes: Vec<AMQPUri>,
    tls: OwnedTLSConfig,
    /// Kept open between scrapes.
    scraper: Mutex<Option<Scraper>>,
}

impl Amqp {
    pub fn new(urls: Vec<Url>, tls: Tls) -> Result<Self> {
        if !(tls.verify && tls.verify_hostname) {
            return Err(
                "certificates are always verified for amqps://, set ssl_ca_certs instead".into(),
            );
        }
        let text = |pem: Vec<u8>| String::from_utf8(pem).map_err(|_| "ca_certs is not PEM");
        let mut nodes = Vec::new();
        for mut url in urls {
            // `amqp://host`, `amqp://host/` and `amqp://host//` all mean the vhost `/`.
            let vhost = match url.path().strip_prefix('/').unwrap_or_default() {
                "" => "%2f".to_owned(),
                path => path.replace('/', "%2f"),
            };
            url.set_path(&vhost);
            url.set_query(None);
            url.set_fragment(None);
            let scheme = if tls.enabled { "amqps" } else { "amqp" };
            url.set_scheme(scheme).expect("all are non-special");
            let mut uri: AMQPUri = url
                .as_str()
                .parse()
                .map_err(|_| "invalid amqp:// broker URL")?;
            uri.query.heartbeat = Some(HEARTBEAT);
            nodes.push(uri);
        }
        Ok(Self {
            runtime: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()?,
            nodes,
            tls: OwnedTLSConfig {
                identity: tls
                    .client
                    .map(|(pem, key)| OwnedIdentity::PKCS8 { pem, key }),
                cert_chain: tls.ca.map(text).transpose()?,
            },
            scraper: Mutex::new(None),
        })
    }

    async fn connect(&self) -> Result<Connection> {
        let mut last_error = None;
        for uri in &self.nodes {
            let options =
                ConnectionProperties::default().with_connection_name("celery-stalk".into());
            let connecting = Connection::connect_uri_with_config(
                uri.clone(),
                options,
                self.tls.clone(),
                lapin::runtime::default_runtime()?,
            );
            match timeout(CONNECT_TIMEOUT, connecting).await {
                Ok(Ok(connection)) => return Ok(connection),
                Ok(Err(e)) => last_error = Some(e.to_string()),
                Err(_) => last_error = Some("connection timed out".into()),
            }
        }
        Err(last_error.unwrap_or_default().into())
    }

    pub fn ping(&self) -> Result<()> {
        self.runtime.block_on(async {
            let connection = self.connect().await?;
            let _ = timeout(CONNECT_TIMEOUT, connection.close(200, "bye".into())).await;
            Ok(())
        })
    }

    pub fn consume(&self, mut handle: impl FnMut(&[Event])) -> Result<()> {
        self.runtime.block_on(async {
            let connection = self.connect().await?;
            let mut events = timeout(BROKER_TIMEOUT, subscribe(&connection)).await??;
            crate::info!("Listening for events");
            let mut bad_events = BadEvents::default();
            while let Some(delivery) = events.next().await {
                let delivery = delivery?;
                let kind = delivery.properties.content_type().as_ref();
                match parse_events(kind.map(|k| k.as_str()), &delivery.data) {
                    Ok(events) => handle(&events),
                    Err(e) => bad_events.log(e),
                }
            }
            Err("the broker ended the event subscription".into())
        })
    }

    pub fn inspect(
        &self,
        known: &BTreeSet<String>,
        nodes: BTreeSet<String>,
    ) -> Result<BTreeMap<String, Queue>> {
        let mut slot = lock(&self.scraper);
        self.runtime.block_on(async {
            if let Some(mut scraper) = slot.take() {
                match scraper.inspect(known, nodes.clone()).await {
                    Ok(queues) => {
                        *slot = Some(scraper);
                        return Ok(queues);
                    }
                    // The broker may have restarted since the last scrape.
                    Err(e) => crate::debug!("Reconnecting for the scrape: {e}"),
                }
            }
            let connection = self.connect().await?;
            let mut scraper = timeout(BROKER_TIMEOUT, Scraper::new(connection)).await??;
            let queues = scraper.inspect(known, nodes).await?;
            *slot = Some(scraper);
            Ok(queues)
        })
    }
}

async fn subscribe(connection: &Connection) -> Result<Consumer> {
    let channel = connection.create_channel().await?;
    let queue = format!("{EVENTS}.{}", unique_id());
    // If we hang, the broker must not hoard events for us.
    let mut arguments = FieldTable::default();
    arguments.insert("x-message-ttl".into(), AMQPValue::LongInt(60_000));
    // The exchange settings have to match Celery's, or RabbitMQ refuses them.
    let durable = ExchangeDeclareOptions {
        durable: true,
        ..Default::default()
    };
    channel
        .exchange_declare(
            EVENTS.into(),
            ExchangeKind::Topic,
            durable,
            FieldTable::default(),
        )
        .await?;
    channel
        .queue_declare(
            queue.as_str().into(),
            QueueDeclareOptions::exclusive().auto_delete(),
            arguments,
        )
        .await?;
    channel
        .queue_bind(
            queue.as_str().into(),
            EVENTS.into(),
            "#".into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;
    let events = consume(&channel, &queue).await?;
    // Ask every worker for a heartbeat now, so we don't start with an empty page.
    broadcast(&channel, "heartbeat", None).await?;
    Ok(events)
}

async fn consume(channel: &Channel, queue: &str) -> Result<Consumer> {
    let options = BasicConsumeOptions {
        no_ack: true,
        ..Default::default()
    };
    Ok(channel
        .basic_consume(queue.into(), "".into(), options, FieldTable::default())
        .await?)
}

/// Send a remote control command to every worker.
async fn broadcast(channel: &Channel, method: &str, reply: Option<(&str, &str)>) -> Result<()> {
    channel
        .exchange_declare(
            PIDBOX.into(),
            ExchangeKind::Fanout,
            ExchangeDeclareOptions::default(),
            FieldTable::default(),
        )
        .await?;
    let expires = reply.map_or(0.0, |_| now() + REPLY_TIMEOUT as f64);
    let mut headers = FieldTable::default();
    headers.insert("clock".into(), AMQPValue::LongInt(1));
    headers.insert("expires".into(), AMQPValue::Double(expires));
    let properties = BasicProperties::default()
        .with_content_type("application/json".into())
        .with_content_encoding("utf-8".into())
        .with_delivery_mode(1)
        .with_headers(headers);
    channel
        .basic_publish(
            PIDBOX.into(),
            "".into(),
            BasicPublishOptions::default(),
            command(method, reply).as_bytes(),
            properties,
        )
        .await?;
    Ok(())
}
