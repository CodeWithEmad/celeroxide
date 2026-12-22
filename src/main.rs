mod broker;
mod metrics;

use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroUsize;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use clap::Parser;
use clap::builder::BoolishValueParser;
use tiny_http::{Header, Request, Response, Server};

use broker::{Broker, Result, now};
use metrics::{Config, Metrics};

static LOG_LEVEL: AtomicU8 = AtomicU8::new(2);

fn log(level: u8, name: &str, message: std::fmt::Arguments) {
    if level <= LOG_LEVEL.load(Ordering::Relaxed) {
        eprintln!("{:.3} {name:<5} {message}", jiff::Timestamp::now());
    }
}
#[macro_export]
macro_rules! error { ($($t:tt)*) => { $crate::log(0, "ERROR", format_args!($($t)*)) } }
#[macro_export]
macro_rules! warn { ($($t:tt)*) => { $crate::log(1, "WARN", format_args!($($t)*)) } }
#[macro_export]
macro_rules! info { ($($t:tt)*) => { $crate::log(2, "INFO", format_args!($($t)*)) } }
#[macro_export]
macro_rules! debug { ($($t:tt)*) => { $crate::log(3, "DEBUG", format_args!($($t)*)) } }

/// A fast Prometheus exporter for Celery.
///
/// Every option can also be set through an environment variable named CE_ plus the
/// option, e.g. CE_BROKER_URL. Repeatable options take a space separated list there.
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// The broker to watch, e.g. redis://1.2.3.4:6379/0
    #[arg(long, env = "CE_BROKER_URL", hide_env_values = true)]
    broker_url: String,

    /// Celery broker transport option, e.g. global_keyprefix=myapp [repeatable]
    #[arg(long, value_name = "KEY=VALUE", value_parser = key_value)]
    broker_transport_option: Vec<(String, String)>,

    /// Celery broker TLS option, e.g. ssl_ca_certs=/etc/ssl/redis.pem [repeatable]
    #[arg(long, value_name = "KEY=VALUE", value_parser = key_value)]
    broker_ssl_option: Vec<(String, String)>,

    /// Accepted for compatibility. Events are always read as JSON, Celery's default
    #[arg(long, env = "CE_ACCEPT_CONTENT")]
    accept_content: Option<String>,

    /// Seconds to wait before reconnecting to a lost broker. 0 exits instead
    #[arg(long, env = "CE_RETRY_INTERVAL", default_value_t = 0)]
    retry_interval: u64,

    /// The host to listen on
    #[arg(long, env = "CE_HOST", default_value = "0.0.0.0")]
    host: String,

    /// The port to listen on
    #[arg(long, env = "CE_PORT", default_value_t = 9808)]
    port: u16,

    /// Buckets of the runtime histogram, in seconds
    #[arg(
        long,
        env = "CE_BUCKETS",
        value_parser = buckets,
        default_value = "0.005,0.01,0.025,0.05,0.075,0.1,0.25,0.5,0.75,1.0,2.5,5.0,7.5,10.0,inf"
    )]
    buckets: Buckets,

    /// Buckets of the queue wait time histogram, in seconds. Needs task_send_sent_event
    /// enabled in the Celery client
    #[arg(
        long,
        env = "CE_QUEUE_WAIT_BUCKETS",
        value_parser = buckets,
        default_value = "0.05,0.1,0.25,0.5,1,2.5,5,10,30,60,120,300,600,1800,inf"
    )]
    queue_wait_buckets: Buckets,

    /// DEBUG, INFO, WARNING or ERROR
    #[arg(long, env = "CE_LOG_LEVEL", default_value = "INFO", value_parser = log_level)]
    log_level: u8,

    /// Report a worker as down after this many seconds without a heartbeat. 0 never does
    #[arg(long, env = "CE_WORKER_TIMEOUT", default_value_t = 300)]
    worker_timeout: u32,

    /// Drop all metrics of a worker after this many seconds without a heartbeat. 0 never
    /// does
    #[arg(long, env = "CE_PURGE_OFFLINE_WORKER_METRICS", default_value_t = 600)]
    purge_offline_worker_metrics: u32,

    /// Label task_sent with hostname="generic" instead of the client's hostname
    #[arg(long, env = "CE_GENERIC_HOSTNAME_TASK_SENT_METRIC", value_parser = BoolishValueParser::new())]
    generic_hostname_task_sent_metric: bool,

    /// Label all other task metrics with hostname="generic" instead of the worker's
    /// hostname
    #[arg(long, env = "CE_GENERIC_HOSTNAME_WORKER_TASK_METRIC", value_parser = BoolishValueParser::new())]
    generic_hostname_worker_task_metric: bool,

    /// Comma separated queues to report even before a worker consumes them
    #[arg(short = 'Q', long, env = "CE_QUEUES", value_delimiter = ',')]
    queues: Vec<String>,

    /// Prefix of every metric name
    #[arg(long, env = "CE_METRIC_PREFIX", default_value = "celery_")]
    metric_prefix: String,

    /// The queue_name label for tasks whose queue is unknown
    #[arg(long, env = "CE_DEFAULT_QUEUE_NAME", default_value = "celery")]
    default_queue_name: String,

    /// Label to add to every metric [repeatable]
    #[arg(long, value_name = "KEY=VALUE", value_parser = key_value)]
    static_label: Vec<(String, String)>,

    /// How many recent tasks to remember, to link a task's start to when it was sent
    #[arg(long, env = "CE_MAX_TASKS", default_value = "100000")]
    max_tasks: NonZeroUsize,
}

fn key_value(s: &str) -> std::result::Result<(String, String), String> {
    let (key, value) = s.split_once('=').ok_or("expected KEY=VALUE")?;
    Ok((key.into(), value.into()))
}

/// A newtype because clap treats a bare `Vec` as a repeatable option.
#[derive(Clone)]
struct Buckets(Vec<f64>);

fn buckets(s: &str) -> std::result::Result<Buckets, String> {
    let mut bounds = Vec::new();
    for part in s.split(',') {
        let bound: f64 = part
            .trim()
            .parse()
            .map_err(|_| format!("'{part}' is not a number"))?;
        bounds.push(bound);
    }
    if !bounds.is_sorted_by(|a, b| a < b) {
        return Err("buckets must be in increasing order".into());
    }
    bounds.pop_if(|b| *b == f64::INFINITY); // Always added on render.
    Ok(Buckets(bounds))
}

fn log_level(s: &str) -> std::result::Result<u8, String> {
    Ok(match s.to_ascii_uppercase().as_str() {
        "CRITICAL" | "ERROR" => 0,
        "WARNING" | "WARN" => 1,
        "INFO" | "SUCCESS" => 2,
        "DEBUG" | "TRACE" => 3,
        _ => return Err("expected DEBUG, INFO, WARNING or ERROR".into()),
    })
}

/// Repeatable options: the command line wins over a space separated env variable.
fn or_env(cli: Vec<(String, String)>, var: &str) -> Result<Vec<(String, String)>> {
    match std::env::var(var) {
        Ok(value) if cli.is_empty() => value
            .split_whitespace()
            .map(|pair| key_value(pair).map_err(|e| format!("{var}: {e}").into()))
            .collect(),
        _ => Ok(cli),
    }
}

fn valid_name(name: &str) -> bool {
    !name.starts_with(|c: char| c.is_ascii_digit())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

struct App {
    broker: Broker,
    metrics: Mutex<Metrics>,
    /// The connection used for scrapes, and the queues to report even when idle.
    scraper: Mutex<(Option<redis::Connection>, BTreeSet<String>)>,
    last_scrape_failed: Mutex<bool>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Panics abort the process, so a poisoned lock can't be observed.
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl App {
    fn scrape(&self) -> Result<String> {
        let result = self.collect();
        *lock(&self.last_scrape_failed) = result.is_err();
        if let Err(e) = &result {
            error!("Failed to scrape metrics: {e}");
        }
        result
    }

    fn collect(&self) -> Result<String> {
        let mut scraper = lock(&self.scraper);
        let (connection, known) = &mut *scraper;
        let queues = loop {
            let (mut c, reused) = match connection.take() {
                Some(c) => (c, true),
                None => (self.broker.connect()?, false),
            };
            match self.broker.inspect(&mut c, known.iter().cloned()) {
                Ok(queues) => {
                    *connection = Some(c);
                    break queues;
                }
                // The broker may have restarted since the last scrape.
                Err(e) if reused => debug!("Reconnecting for the scrape: {e}"),
                Err(e) => return Err(e),
            }
        };
        // Keep reporting a queue after its last worker is gone. That is when it matters.
        known.extend(queues.keys().cloned());

        let mut metrics = lock(&self.metrics);
        metrics.queues = queues;
        metrics.expire(now());
        Ok(metrics.render())
    }

    fn health(&self) -> Result<String> {
        let uri = &self.broker.uri;
        self.broker
            .ping()
            .map_err(|e| format!("Failed to connect to broker: '{uri}': {e}"))?;
        // Retry a failed scrape, so one hiccup doesn't leave us unhealthy.
        if *lock(&self.last_scrape_failed) {
            self.scrape()
                .map_err(|e| format!("Connected to the broker {uri}, but unable to scrape: {e}"))?;
        }
        Ok(format!("Connected to the broker {uri}"))
    }

    fn respond(&self, request: Request) {
        const TEXT: &str = "text/plain; version=0.0.4; charset=utf-8";
        const HTML: &str = "text/html; charset=utf-8";
        let path = request.url().split('?').next().unwrap_or_default();
        let (status, kind, body) = match path {
            "/metrics" => match self.scrape() {
                Ok(body) => (200, TEXT, body),
                Err(e) => (500, TEXT, format!("Failed to scrape metrics: {e}")),
            },
            "/health" => match self.health() {
                Ok(body) => (200, TEXT, body),
                Err(e) => (500, TEXT, e.to_string()),
            },
            "/" => (
                200,
                HTML,
                "<!doctype html><html lang=\"en\"><title>celery-stalk</title>\
                 <h1>celery-stalk</h1><p><a href=\"/metrics\">Metrics</a></p></html>"
                    .into(),
            ),
            _ => (404, TEXT, "Not found".into()),
        };
        let header = Header::from_bytes("Content-Type", kind).expect("static header is valid");
        let response = Response::from_string(body)
            .with_status_code(status)
            .with_header(header);
        if let Err(e) = request.respond(response) {
            debug!("Client went away: {e}");
        }
    }
}

fn run(cli: Cli) -> Result<()> {
    LOG_LEVEL.store(cli.log_level, Ordering::Relaxed);
    let transport: HashMap<_, _> =
        or_env(cli.broker_transport_option, "CE_BROKER_TRANSPORT_OPTION")?
            .into_iter()
            .collect();
    let ssl: HashMap<_, _> = or_env(cli.broker_ssl_option, "CE_BROKER_SSL_OPTION")?
        .into_iter()
        .collect();
    let static_labels = or_env(cli.static_label, "CE_STATIC_LABEL")?;
    for name in static_labels
        .iter()
        .map(|(k, _)| k)
        .chain([&cli.metric_prefix])
    {
        if !valid_name(name) {
            return Err(format!("'{name}' can't be used in a Prometheus name").into());
        }
    }
    if let Some(accept) = &cli.accept_content
        && accept.split(',').any(|c| !c.trim().ends_with("json"))
    {
        warn!("Only JSON events are supported, ignoring the rest of --accept-content {accept}");
    }

    let app = Arc::new(App {
        broker: Broker::new(&cli.broker_url, &transport, &ssl)?,
        metrics: Mutex::new(Metrics::new(Config {
            prefix: cli.metric_prefix,
            static_labels,
            buckets: cli.buckets.0,
            queue_wait_buckets: cli.queue_wait_buckets.0,
            worker_timeout: cli.worker_timeout.into(),
            purge_after: cli.purge_offline_worker_metrics.into(),
            generic_sent: cli.generic_hostname_task_sent_metric,
            generic_worker: cli.generic_hostname_worker_task_metric,
            default_queue: cli.default_queue_name,
            max_tasks: cli.max_tasks,
        })),
        scraper: Mutex::new((
            None,
            cli.queues.into_iter().filter(|q| !q.is_empty()).collect(),
        )),
        last_scrape_failed: Mutex::new(false),
    });

    // As PID 1 in a container, SIGTERM is ignored unless there is a handler.
    ctrlc::set_handler(|| std::process::exit(0))?;

    let server = Arc::new(
        Server::http((cli.host.as_str(), cli.port))
            .map_err(|e| format!("can't listen on {}:{}: {e}", cli.host, cli.port))?,
    );
    info!(
        "celery-stalk {} listening on http://{}",
        env!("CARGO_PKG_VERSION"),
        server.server_addr()
    );
    // Two threads, so a slow scrape can't fail the health check.
    for _ in 0..2 {
        let (server, app) = (server.clone(), app.clone());
        std::thread::spawn(move || {
            for request in server.incoming_requests() {
                app.respond(request);
            }
        });
    }

    loop {
        let Err(e) = app.broker.consume(|events| {
            let now = now();
            let mut metrics = lock(&app.metrics);
            for event in events {
                metrics.event(event, now);
            }
        }) else {
            continue;
        };
        if cli.retry_interval == 0 {
            return Err(e);
        }
        error!("Lost the broker, retrying in {}s: {e}", cli.retry_interval);
        std::thread::sleep(Duration::from_secs(cli.retry_interval));
    }
}

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e}");
            ExitCode::FAILURE
        }
    }
}
