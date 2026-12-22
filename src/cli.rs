//! Command line options, compatible with celery-exporter's.

use std::num::NonZeroUsize;

use clap::Parser;
use clap::builder::BoolishValueParser;

use crate::broker::Result;

/// A fast Prometheus exporter for Celery.
///
/// Every option can also be set through an environment variable named CE_ plus the
/// option, e.g. CE_BROKER_URL. Repeatable options take a space separated list there.
#[derive(Parser)]
#[command(version)]
pub struct Cli {
    /// The broker to watch, e.g. redis://1.2.3.4:6379/0 or amqp://user:pass@1.2.3.4/vhost.
    /// Separate the nodes of a cluster with ;
    #[arg(long, env = "CE_BROKER_URL", hide_env_values = true)]
    pub broker_url: String,

    /// Celery broker transport option, e.g. global_keyprefix=myapp [repeatable]
    #[arg(long, value_name = "KEY=VALUE", value_parser = key_value)]
    pub broker_transport_option: Vec<(String, String)>,

    /// Celery broker TLS option, e.g. ssl_ca_certs=/etc/ssl/redis.pem [repeatable]
    #[arg(long, value_name = "KEY=VALUE", value_parser = key_value)]
    pub broker_ssl_option: Vec<(String, String)>,

    /// Accepted for compatibility. Events are always read as JSON, Celery's default
    #[arg(long, env = "CE_ACCEPT_CONTENT")]
    pub accept_content: Option<String>,

    /// Seconds to wait before reconnecting to a lost broker. 0 exits instead
    #[arg(long, env = "CE_RETRY_INTERVAL", default_value_t = 0)]
    pub retry_interval: u64,

    /// The host to listen on
    #[arg(long, env = "CE_HOST", default_value = "0.0.0.0")]
    pub host: String,

    /// The port to listen on
    #[arg(long, env = "CE_PORT", default_value_t = 9808)]
    pub port: u16,

    /// Buckets of the runtime histogram, in seconds
    #[arg(
        long,
        env = "CE_BUCKETS",
        value_parser = buckets,
        default_value = "0.005,0.01,0.025,0.05,0.075,0.1,0.25,0.5,0.75,1.0,2.5,5.0,7.5,10.0,inf"
    )]
    pub buckets: Buckets,

    /// Buckets of the queue wait time histogram, in seconds. Needs task_send_sent_event
    /// enabled in the Celery client
    #[arg(
        long,
        env = "CE_QUEUE_WAIT_BUCKETS",
        value_parser = buckets,
        default_value = "0.05,0.1,0.25,0.5,1,2.5,5,10,30,60,120,300,600,1800,inf"
    )]
    pub queue_wait_buckets: Buckets,

    /// DEBUG, INFO, WARNING or ERROR
    #[arg(long, env = "CE_LOG_LEVEL", default_value = "INFO", value_parser = log_level)]
    pub log_level: u8,

    /// Report a worker as down after this many seconds without a heartbeat. 0 never does
    #[arg(long, env = "CE_WORKER_TIMEOUT", default_value_t = 300)]
    pub worker_timeout: u32,

    /// Drop all metrics of a worker after this many seconds without a heartbeat. 0 never
    /// does
    #[arg(long, env = "CE_PURGE_OFFLINE_WORKER_METRICS", default_value_t = 600)]
    pub purge_offline_worker_metrics: u32,

    /// Label task_sent with hostname="generic" instead of the client's hostname
    #[arg(long, env = "CE_GENERIC_HOSTNAME_TASK_SENT_METRIC", value_parser = BoolishValueParser::new())]
    pub generic_hostname_task_sent_metric: bool,

    /// Label all other task metrics with hostname="generic" instead of the worker's
    /// hostname
    #[arg(long, env = "CE_GENERIC_HOSTNAME_WORKER_TASK_METRIC", value_parser = BoolishValueParser::new())]
    pub generic_hostname_worker_task_metric: bool,

    /// Comma separated queues to report even before a worker consumes them
    #[arg(short = 'Q', long, env = "CE_QUEUES", value_delimiter = ',')]
    pub queues: Vec<String>,

    /// Prefix of every metric name
    #[arg(long, env = "CE_METRIC_PREFIX", default_value = "celery_")]
    pub metric_prefix: String,

    /// The queue_name label for tasks whose queue is unknown
    #[arg(long, env = "CE_DEFAULT_QUEUE_NAME", default_value = "celery")]
    pub default_queue_name: String,

    /// Label to add to every metric [repeatable]
    #[arg(long, value_name = "KEY=VALUE", value_parser = key_value)]
    pub static_label: Vec<(String, String)>,

    /// How many recent tasks to remember, to link a task's start to when it was sent
    #[arg(long, env = "CE_MAX_TASKS", default_value = "100000")]
    pub max_tasks: NonZeroUsize,
}

fn key_value(s: &str) -> std::result::Result<(String, String), String> {
    let (key, value) = s.split_once('=').ok_or("expected KEY=VALUE")?;
    Ok((key.into(), value.into()))
}

/// A newtype because clap treats a bare `Vec` as a repeatable option.
#[derive(Clone)]
pub struct Buckets(pub Vec<f64>);

fn buckets(s: &str) -> std::result::Result<Buckets, String> {
    let mut bounds = Vec::new();
    for part in s.split(',') {
        let bound: f64 = part
            .trim()
            .parse()
            .map_err(|_| format!("'{part}' is not a number"))?;
        bounds.push(bound);
    }
    if bounds.iter().any(|b| b.is_nan()) || !bounds.is_sorted_by(|a, b| a < b) {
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
pub fn or_env(cli: Vec<(String, String)>, var: &str) -> Result<Vec<(String, String)>> {
    match std::env::var(var) {
        Ok(value) if cli.is_empty() => value
            .split_whitespace()
            .map(|pair| key_value(pair).map_err(|e| format!("{var}: {e}").into()))
            .collect(),
        _ => Ok(cli),
    }
}

/// Labels that some metric already has. A static label must not repeat them.
const RESERVED_LABELS: [&str; 5] = ["name", "hostname", "queue_name", "exception", "le"];

pub fn check_labels(labels: &[(String, String)]) -> Result<()> {
    for (i, (name, _)) in labels.iter().enumerate() {
        if name.is_empty() || name.starts_with("__") || !valid_name(name) {
            return Err(format!("'{name}' is not a valid Prometheus label").into());
        }
        if RESERVED_LABELS.contains(&name.as_str()) {
            return Err(format!("static label '{name}' is already used by a metric").into());
        }
        if labels[..i].iter().any(|(other, _)| other == name) {
            return Err(format!("static label '{name}' is set twice").into());
        }
    }
    Ok(())
}

pub fn check_prefix(prefix: &str) -> Result<()> {
    if valid_name(&prefix.replace(':', "_")) {
        return Ok(());
    }
    Err(format!("'{prefix}' can't start a Prometheus metric name").into())
}

fn valid_name(name: &str) -> bool {
    !name.starts_with(|c: char| c.is_ascii_digit())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn help_and_defaults_are_consistent() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
        let cli = Cli::parse_from(["celery-stalk", "--broker-url", "redis://h"]);
        assert_eq!(cli.buckets.0.len(), 14);
        assert_eq!(cli.queue_wait_buckets.0.last(), Some(&1800.0));
    }

    #[test]
    fn bucket_lists() {
        assert_eq!(buckets("1, 2.5,inf").unwrap().0, [1.0, 2.5]);
        assert_eq!(buckets("1,+Inf").unwrap().0, [1.0]);
        assert!(buckets("2,1").is_err());
        assert!(buckets("1,1").is_err());
        assert!(buckets("a").is_err());
        assert!(buckets("nan").is_err());
    }

    #[test]
    fn static_labels_and_prefixes_that_break_the_output() {
        let check = |names: &[&str]| {
            let labels: Vec<_> = names.iter().map(|n| (n.to_string(), "x".into())).collect();
            check_labels(&labels).is_ok()
        };
        assert!(check(&["env", "team_1"]));
        for bad in [
            &["hostname"][..],
            &[""],
            &["1a"],
            &["a-b"],
            &["__x"],
            &["a", "a"],
        ] {
            assert!(!check(bad), "{bad:?}");
        }
        assert!(check_prefix("").is_ok() && check_prefix("shop:celery_").is_ok());
        assert!(check_prefix("1_").is_err() && check_prefix("a-").is_err());
    }
}
