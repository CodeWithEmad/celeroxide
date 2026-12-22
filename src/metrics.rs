//! Celery events in, Prometheus text out. No I/O here, so everything is unit-testable.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::num::NonZeroUsize;
use std::sync::Arc;

use lru::LruCache;
use serde::{Deserialize, Deserializer};

/// One Celery event. Only the fields that end up in a metric are kept.
#[derive(Deserialize, Default)]
#[serde(default)]
pub struct Event<'a> {
    #[serde(borrow, rename = "type")]
    pub kind: Cow<'a, str>,
    #[serde(borrow)]
    pub hostname: Cow<'a, str>,
    #[serde(borrow)]
    pub uuid: Cow<'a, str>,
    pub timestamp: f64,
    pub name: Option<Cow<'a, str>>,
    // For these two a JSON null overwrites the previous value, so null and missing differ.
    #[serde(deserialize_with = "nullable")]
    pub queue: Option<Option<String>>,
    #[serde(deserialize_with = "nullable")]
    pub eta: Option<Option<String>>,
    pub exception: Option<Cow<'a, str>>,
    pub runtime: Option<f64>,
    pub active: Option<u64>,
}

fn nullable<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Option<String>>, D::Error> {
    Option::deserialize(d).map(Some)
}

/// Worker-side counters, in the order they are rendered around `task_failed`.
const COUNTERS: [(&str, &str); 6] = [
    ("received", "Sent when the worker receives a task."),
    ("started", "Sent just before the worker executes the task."),
    ("succeeded", "Sent if the task executed successfully."),
    (
        "rejected",
        "The task was rejected by the worker, possibly to be re-queued or moved to a dead letter queue.",
    ),
    ("revoked", "Sent if the task has been revoked."),
    (
        "retried",
        "Sent if the task failed, but will be retried in the future.",
    ),
];

/// Celery's state precedence: a lower number is a later state in a task's life.
fn precedence(subject: &str) -> Option<u8> {
    Some(match subject {
        "succeeded" => 0,
        "failed" => 1,
        "revoked" => 3,
        "started" => 4,
        "received" => 5,
        "rejected" => 6,
        "retried" => RETRY,
        "sent" => PENDING,
        _ => return None,
    })
}
const RETRY: u8 = 7;
const PENDING: u8 = 8;

struct Task {
    state: u8,
    name: Arc<str>,
    hostname: Arc<str>,
    queue: Arc<str>,
    sent: Option<f64>,
    eta: Option<f64>,
}

struct Histogram {
    /// Per-bucket counts, made cumulative on render. The last one is `+Inf`.
    counts: Box<[u64]>,
    sum: f64,
}

impl Histogram {
    fn observe(slot: &mut Option<Self>, bounds: &[f64], value: f64) {
        let h = slot.get_or_insert_with(|| Self {
            counts: vec![0; bounds.len() + 1].into(),
            sum: 0.0,
        });
        h.counts[bounds.partition_point(|b| *b < value)] += 1;
        h.sum += value;
    }
}

/// Task name, hostname, queue.
type Labels = (Arc<str>, Arc<str>, Arc<str>);

/// Every metric that shares one label set.
#[derive(Default)]
struct Series {
    sent: Option<u64>,
    counters: [u64; COUNTERS.len()],
    failed: BTreeMap<Box<str>, u64>,
    runtime: Option<Histogram>,
    queue_wait: Option<Histogram>,
    /// Only set for `hostname="generic"`, which no worker lifecycle ever purges.
    generic_seen: Option<f64>,
}

#[derive(Default)]
struct Worker {
    up: bool,
    active: Option<u64>,
    /// `None` once we stop tracking the worker.
    last_seen: Option<f64>,
    forgotten: bool,
}

#[derive(Default, Clone, Copy, PartialEq, Debug)]
pub struct Queue {
    pub length: u64,
    pub workers: u64,
    pub processes: u64,
}

pub struct Config {
    pub prefix: String,
    pub static_labels: Vec<(String, String)>,
    pub buckets: Vec<f64>,
    pub queue_wait_buckets: Vec<f64>,
    pub worker_timeout: f64,
    pub purge_after: f64,
    pub generic_sent: bool,
    pub generic_worker: bool,
    pub default_queue: String,
    pub max_tasks: NonZeroUsize,
}

pub struct Metrics {
    config: Config,
    /// Rendered once: `,key="value"` for each static label.
    static_labels: String,
    default_queue: Arc<str>,
    unknown_name: Arc<str>,
    generic: Arc<str>,
    tasks: LruCache<Box<str>, Task>,
    series: BTreeMap<Labels, Series>,
    workers: BTreeMap<Box<str>, Worker>,
    pub queues: BTreeMap<String, Queue>,
}

impl Metrics {
    pub fn new(config: Config) -> Self {
        let mut static_labels = String::new();
        for (key, value) in &config.static_labels {
            label(&mut static_labels, key, value);
        }
        Self {
            static_labels,
            default_queue: config.default_queue.as_str().into(),
            unknown_name: "None".into(),
            generic: "generic".into(),
            tasks: LruCache::unbounded(),
            series: BTreeMap::new(),
            workers: BTreeMap::new(),
            queues: BTreeMap::new(),
            config,
        }
    }

    pub fn event(&mut self, event: &Event, now: f64) {
        match event.kind.split_once('-') {
            Some(("task", subject)) => self.task_event(subject, event, now),
            Some(("worker", subject)) => self.worker_event(subject, event),
            _ => {}
        }
    }

    fn worker_event(&mut self, subject: &str, event: &Event) {
        let host = node_host(&event.hostname);
        match subject {
            "online" | "heartbeat" => {
                if !self.workers.contains_key(host) {
                    self.workers.insert(host.into(), Worker::default());
                }
                let worker = self.workers.get_mut(host).expect("just inserted");
                worker.up = true;
                worker.last_seen = Some(event.timestamp);
                worker.forgotten = false;
                if subject == "heartbeat" {
                    worker.active = Some(event.active.unwrap_or(0));
                }
            }
            "offline" => {
                if let Some(worker) = self.workers.get_mut(host) {
                    worker.forget(self.config.purge_after);
                }
            }
            _ => {}
        }
    }

    fn task_event(&mut self, subject: &str, event: &Event, now: f64) {
        let Some(state) = precedence(subject) else {
            return;
        };
        let host = node_host(&event.hostname);

        if !self.tasks.contains(&*event.uuid) {
            // Evict here rather than through the cache's own capacity, which would
            // allocate the whole table up front.
            if self.tasks.len() >= self.config.max_tasks.get() {
                self.tasks.pop_lru();
            }
            let task = Task {
                state: PENDING,
                name: self.unknown_name.clone(),
                hostname: host.into(),
                queue: self.default_queue.clone(),
                sent: None,
                eta: None,
            };
            self.tasks.put((*event.uuid).into(), task);
        }
        let task = self.tasks.get_mut(&*event.uuid).expect("just inserted");

        // Events can arrive out of order. A late one must not undo a later state, and a
        // late task-received only contributes the fields it is the authority on.
        let late = state != RETRY && task.state != RETRY && state > task.state;
        if !late {
            task.state = state;
        }
        if let Some(name) = &event.name {
            replace(&mut task.name, name);
        }
        if let Some(eta) = &event.eta {
            task.eta = eta.as_deref().and_then(parse_eta);
        }
        if !(late && subject == "received") {
            replace(&mut task.hostname, host);
            if let Some(queue) = &event.queue {
                replace(&mut task.queue, queue.as_deref().unwrap_or("None"));
            }
        }
        if subject == "sent" {
            task.sent = Some(event.timestamp);
        }

        let generic = if subject == "sent" {
            self.config.generic_sent
        } else {
            self.config.generic_worker
        };
        let hostname = if generic {
            &self.generic
        } else {
            &task.hostname
        };
        let key = (task.name.clone(), hostname.clone(), task.queue.clone());
        let series = self.series.entry(key).or_default();
        if generic {
            series.generic_seen = Some(now);
        }

        if subject == "failed" {
            let class = exception_class(event.exception.as_deref().unwrap_or(""));
            match series.failed.get_mut(class) {
                Some(count) => *count += 1,
                None => {
                    series.failed.insert(class.into(), 1);
                }
            }
        } else {
            // Every counter shows up at zero as soon as a task is seen, so that rate()
            // catches the first failure.
            if !series.failed.contains_key("") {
                series.failed.insert("".into(), 0);
            }
            if subject == "sent" {
                *series.sent.get_or_insert(0) += 1;
            } else if let Some(i) = COUNTERS.iter().position(|(name, _)| *name == subject) {
                series.counters[i] += 1;
            }
        }

        if subject == "started"
            && let Some(sent) = task.sent
        {
            // Countdown and retry backoff are deliberate, not time spent queueing. Clock
            // skew between hosts can push the result below zero.
            let ready = task.eta.map_or(sent, |eta| eta.max(sent));
            let wait = (event.timestamp - ready).max(0.0);
            Histogram::observe(
                &mut series.queue_wait,
                &self.config.queue_wait_buckets,
                wait,
            );
        }
        if subject == "succeeded"
            && let Some(runtime) = event.runtime
        {
            Histogram::observe(&mut series.runtime, &self.config.buckets, runtime);
        }
    }

    /// Mark silent workers as down and, later, drop everything labeled with them.
    pub fn expire(&mut self, now: f64) {
        let (timeout, purge_after) = (self.config.worker_timeout, self.config.purge_after);
        let mut purged = BTreeSet::new();
        self.workers.retain(|host, worker| {
            let Some(last_seen) = worker.last_seen else {
                return true;
            };
            let silent = now - last_seen;
            if timeout > 0.0 && silent > timeout && !worker.forgotten {
                crate::info!("Have not seen {host} for {silent:.0}s, marking it as down");
                worker.forget(purge_after);
            }
            if purge_after > 0.0 && silent > purge_after {
                crate::info!("Have not seen {host} for {silent:.0}s, purging its metrics");
                purged.insert(host.clone());
                return false;
            }
            true
        });
        if purge_after > 0.0 {
            self.series.retain(|(_, host, _), series| {
                !purged.contains(&**host)
                    && series.generic_seen.is_none_or(|t| now - t <= purge_after)
            });
        }
    }

    pub fn render(&self) -> String {
        let mut out = String::with_capacity(4096 + self.series.len() * 2048);
        let p = &self.config.prefix;

        self.family(
            &mut out,
            "task_sent_total",
            "counter",
            "Sent when a task message is published.",
        );
        for (key, sent) in self
            .series
            .iter()
            .filter_map(|(k, s)| Some((k, s.sent.as_ref()?)))
        {
            self.task_sample(&mut out, "task_sent_total", key, "", sent);
        }
        for (i, (name, help)) in COUNTERS.iter().enumerate() {
            let metric = format!("task_{name}_total");
            self.family(&mut out, &metric, "counter", help);
            for (key, series) in &self.series {
                self.task_sample(&mut out, &metric, key, "", series.counters[i]);
            }
        }
        self.family(
            &mut out,
            "task_failed_total",
            "counter",
            "Sent if the execution of the task failed.",
        );
        for (key, series) in &self.series {
            for (exception, count) in &series.failed {
                let mut extra = String::new();
                label(&mut extra, "exception", exception);
                self.task_sample(&mut out, "task_failed_total", key, &extra, count);
            }
        }

        self.family(
            &mut out,
            "worker_up",
            "gauge",
            "Indicates if a worker has recently sent a heartbeat.",
        );
        for (host, worker) in &self.workers {
            self.sample(&mut out, "worker_up", "hostname", host, worker.up as u64);
        }
        self.family(
            &mut out,
            "worker_tasks_active",
            "gauge",
            "The number of tasks the worker is currently processing",
        );
        for (host, active) in self
            .workers
            .iter()
            .filter_map(|(h, w)| Some((h, w.active?)))
        {
            self.sample(&mut out, "worker_tasks_active", "hostname", host, active);
        }

        self.histogram(
            &mut out,
            "task_runtime",
            "Histogram of task runtime measurements.",
            &self.config.buckets,
            |s| s.runtime.as_ref(),
        );
        self.histogram(
            &mut out,
            "task_queue_wait_time",
            "Histogram of the time tasks spend waiting in the queue before being executed, excluding deliberate ETA/countdown delay.",
            &self.config.queue_wait_buckets,
            |s| s.queue_wait.as_ref(),
        );

        type Get = fn(&Queue) -> u64;
        let gauges: [(&str, &str, Get); 3] = [
            (
                "queue_length",
                "The number of message in broker queue.",
                |q| q.length,
            ),
            (
                "active_worker_count",
                "The number of active workers in broker queue.",
                |q| q.workers,
            ),
            (
                "active_process_count",
                "The number of active processes in broker queue.",
                |q| q.processes,
            ),
        ];
        for (metric, help, get) in gauges {
            self.family(&mut out, metric, "gauge", help);
            for (name, queue) in &self.queues {
                self.sample(&mut out, metric, "queue_name", name, get(queue));
            }
        }

        self.family(
            &mut out,
            "exporter_tracked_tasks",
            "gauge",
            "Tasks the exporter currently keeps in memory.",
        );
        let _ = writeln!(
            out,
            "{p}exporter_tracked_tasks{} {}",
            braces(&self.static_labels),
            self.tasks.len()
        );
        out
    }

    fn family(&self, out: &mut String, metric: &str, kind: &str, help: &str) {
        let p = &self.config.prefix;
        let _ = write!(
            out,
            "# HELP {p}{metric} {help}\n# TYPE {p}{metric} {kind}\n"
        );
    }

    fn sample(&self, out: &mut String, metric: &str, key: &str, value: &str, number: u64) {
        let _ = write!(out, "{}{metric}{{{key}=\"", self.config.prefix);
        escape(out, value);
        let _ = writeln!(out, "\"{}}} {number}", self.static_labels);
    }

    fn task_sample(
        &self,
        out: &mut String,
        metric: &str,
        (name, hostname, queue): &Labels,
        extra: &str,
        number: impl std::fmt::Display,
    ) {
        let _ = write!(out, "{}{metric}{{name=\"", self.config.prefix);
        escape(out, name);
        out.push('"');
        label(out, "hostname", hostname);
        label(out, "queue_name", queue);
        let _ = writeln!(out, "{extra}{}}} {number}", self.static_labels);
    }

    fn histogram(
        &self,
        out: &mut String,
        metric: &str,
        help: &str,
        bounds: &[f64],
        get: impl Fn(&Series) -> Option<&Histogram>,
    ) {
        self.family(out, metric, "histogram", help);
        let (bucket, count, sum) = (
            format!("{metric}_bucket"),
            format!("{metric}_count"),
            format!("{metric}_sum"),
        );
        // `{:?}` keeps the trailing `.0` that the Python client writes.
        let les: Vec<String> = bounds
            .iter()
            .map(|b| format!(",le=\"{b:?}\""))
            .chain([",le=\"+Inf\"".into()])
            .collect();
        for (key, h) in self.series.iter().filter_map(|(k, s)| Some((k, get(s)?))) {
            let mut total = 0;
            for (n, le) in h.counts.iter().zip(&les) {
                total += n;
                self.task_sample(out, &bucket, key, le, total);
            }
            self.task_sample(out, &count, key, "", total);
            self.task_sample(out, &sum, key, "", h.sum);
        }
    }
}

impl Worker {
    fn forget(&mut self, purge_after: f64) {
        if self.last_seen.is_none() {
            return;
        }
        self.up = false;
        self.active = Some(0);
        self.forgotten = true;
        // With purging on, the timestamp is still needed to know when to purge.
        if purge_after == 0.0 {
            self.last_seen = None;
        }
    }
}

fn replace(slot: &mut Arc<str>, value: &str) {
    if **slot != *value {
        *slot = value.into();
    }
}

/// `worker1@host` and `gen531@host` both become `host`, to keep PIDs out of labels.
fn node_host(node: &str) -> &str {
    node.split_once('@').map_or(node, |(_, host)| host)
}

/// `ValueError('boom')` becomes `ValueError`.
fn exception_class(repr: &str) -> &str {
    match repr.split_once('(') {
        Some((class, _))
            if !class.is_empty() && class.chars().all(|c| c.is_alphanumeric() || c == '_') =>
        {
            class
        }
        _ => "UnknownException",
    }
}

fn parse_eta(eta: &str) -> Option<f64> {
    let timestamp = eta
        .parse::<jiff::Timestamp>()
        // No offset: Celery writes these in UTC.
        .or_else(|_| format!("{eta}Z").parse::<jiff::Timestamp>());
    Some(timestamp.ok()?.as_microsecond() as f64 / 1e6)
}

fn label(out: &mut String, key: &str, value: &str) {
    let _ = write!(out, ",{key}=\"");
    escape(out, value);
    out.push('"');
}

fn escape(out: &mut String, value: &str) {
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
}

/// Static labels are stored with a leading comma, which a metric with no other labels
/// must drop.
fn braces(labels: &str) -> String {
    match labels.strip_prefix(',') {
        Some(rest) => format!("{{{rest}}}"),
        None => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config {
            prefix: "celery_".into(),
            static_labels: vec![],
            buckets: vec![0.5, 1.0],
            queue_wait_buckets: vec![1.0, 10.0],
            worker_timeout: 5.0,
            purge_after: 10.0,
            generic_sent: false,
            generic_worker: false,
            default_queue: "celery".into(),
            max_tasks: NonZeroUsize::new(100).unwrap(),
        }
    }

    fn feed(m: &mut Metrics, now: f64, json: &str) {
        m.event(&serde_json::from_str(json).unwrap(), now);
    }

    #[track_caller]
    fn has(m: &Metrics, line: &str) {
        let out = m.render();
        assert!(out.lines().any(|l| l == line), "missing {line}\n{out}");
    }

    #[track_caller]
    fn lacks(m: &Metrics, text: &str) {
        let out = m.render();
        assert!(!out.contains(text), "unexpected {text}\n{out}");
    }

    const SENT: &str = r#"{"type":"task-sent","uuid":"1","hostname":"gen1@web","timestamp":100,"name":"add","queue":"q","eta":null}"#;
    const RECEIVED: &str = r#"{"type":"task-received","uuid":"1","hostname":"w@box","timestamp":101,"name":"add","eta":null}"#;
    const STARTED: &str =
        r#"{"type":"task-started","uuid":"1","hostname":"w@box","timestamp":103}"#;
    const SUCCEEDED: &str =
        r#"{"type":"task-succeeded","uuid":"1","hostname":"w@box","timestamp":104,"runtime":0.7}"#;

    #[test]
    fn task_lifecycle() {
        let mut m = Metrics::new(config());
        for e in [SENT, RECEIVED, STARTED, SUCCEEDED] {
            feed(&mut m, 0.0, e);
        }
        let box_ = r#"{name="add",hostname="box",queue_name="q"}"#;
        has(
            &m,
            r#"celery_task_sent_total{name="add",hostname="web",queue_name="q"} 1"#,
        );
        has(&m, &format!("celery_task_received_total{box_} 1"));
        has(&m, &format!("celery_task_started_total{box_} 1"));
        has(&m, &format!("celery_task_succeeded_total{box_} 1"));
        has(&m, &format!("celery_task_retried_total{box_} 0"));
        has(
            &m,
            r#"celery_task_failed_total{name="add",hostname="box",queue_name="q",exception=""} 0"#,
        );
        has(
            &m,
            r#"celery_task_runtime_bucket{name="add",hostname="box",queue_name="q",le="0.5"} 0"#,
        );
        has(
            &m,
            r#"celery_task_runtime_bucket{name="add",hostname="box",queue_name="q",le="1.0"} 1"#,
        );
        has(
            &m,
            r#"celery_task_runtime_bucket{name="add",hostname="box",queue_name="q",le="+Inf"} 1"#,
        );
        has(&m, &format!("celery_task_runtime_sum{box_} 0.7"));
        // Sent at 100, started at 103.
        has(&m, &format!("celery_task_queue_wait_time_sum{box_} 3"));
        // Producers never get a task_sent series for the worker's host.
        lacks(&m, r#"celery_task_sent_total{name="add",hostname="box""#);
    }

    #[test]
    fn late_received_does_not_move_the_task_to_another_host() {
        let mut m = Metrics::new(config());
        feed(&mut m, 0.0, SENT);
        feed(&mut m, 0.0, STARTED);
        feed(
            &mut m,
            0.0,
            r#"{"type":"task-received","uuid":"1","hostname":"w@other","timestamp":101,"name":"add"}"#,
        );
        has(
            &m,
            r#"celery_task_received_total{name="add",hostname="box",queue_name="q"} 1"#,
        );
        lacks(&m, "other");
    }

    #[test]
    fn eta_is_not_queue_time() {
        for (eta, wait) in [
            ("1970-01-01T00:01:42+00:00", "1"),
            ("1970-01-01T01:01:42.500000+01:00", "0.5"),
            ("1970-01-01T00:01:42", "1"),
            ("1970-01-01T00:09:00+00:00", "0"),
            ("garbage", "3"),
        ] {
            let mut m = Metrics::new(config());
            feed(
                &mut m,
                0.0,
                &SENT.replace(r#""eta":null"#, &format!(r#""eta":"{eta}""#)),
            );
            feed(&mut m, 0.0, STARTED);
            has(
                &m,
                &format!(
                    r#"celery_task_queue_wait_time_sum{{name="add",hostname="box",queue_name="q"}} {wait}"#
                ),
            );
        }
    }

    #[test]
    fn retry_without_eta_clears_the_previous_one() {
        let mut m = Metrics::new(config());
        feed(
            &mut m,
            0.0,
            &SENT.replace(r#""eta":null"#, r#""eta":"1970-01-01T00:09:00+00:00""#),
        );
        feed(&mut m, 0.0, SENT);
        feed(&mut m, 0.0, STARTED);
        has(
            &m,
            r#"celery_task_queue_wait_time_sum{name="add",hostname="box",queue_name="q"} 3"#,
        );
    }

    #[test]
    fn failures_are_labeled_by_exception_class() {
        let mut m = Metrics::new(config());
        for (i, exception) in ["ValueError('a(b')", "KeyError(1)", "weird", "a.B(1)"]
            .iter()
            .enumerate()
        {
            feed(
                &mut m,
                0.0,
                &format!(
                    r#"{{"type":"task-failed","uuid":"{i}","hostname":"w@box","timestamp":1,"exception":"{exception}"}}"#
                ),
            );
        }
        for (class, n) in [("ValueError", 1), ("KeyError", 1), ("UnknownException", 2)] {
            has(
                &m,
                &format!(
                    r#"celery_task_failed_total{{name="None",hostname="box",queue_name="celery",exception="{class}"}} {n}"#
                ),
            );
        }
        lacks(&m, r#"exception="""#);
    }

    #[test]
    fn worker_goes_down_and_is_purged() {
        let mut m = Metrics::new(config());
        feed(
            &mut m,
            0.0,
            r#"{"type":"worker-heartbeat","hostname":"w@box","timestamp":100,"active":3}"#,
        );
        for e in [SENT, STARTED] {
            feed(&mut m, 0.0, e);
        }
        has(&m, r#"celery_worker_up{hostname="box"} 1"#);
        has(&m, r#"celery_worker_tasks_active{hostname="box"} 3"#);
        m.expire(106.0);
        has(&m, r#"celery_worker_up{hostname="box"} 0"#);
        has(&m, r#"celery_worker_tasks_active{hostname="box"} 0"#);
        m.expire(111.0);
        lacks(&m, r#"hostname="box""#);
        has(
            &m,
            r#"celery_task_sent_total{name="add",hostname="web",queue_name="q"} 1"#,
        );
        // A late goodbye must not bring it back.
        feed(
            &mut m,
            0.0,
            r#"{"type":"worker-offline","hostname":"w@box","timestamp":100}"#,
        );
        lacks(&m, r#"celery_worker_up{"#);
    }

    #[test]
    fn zero_disables_timeout_and_purge() {
        let mut m = Metrics::new(Config {
            worker_timeout: 0.0,
            purge_after: 0.0,
            ..config()
        });
        feed(
            &mut m,
            0.0,
            r#"{"type":"worker-online","hostname":"w@box","timestamp":1}"#,
        );
        m.expire(1e9);
        has(&m, r#"celery_worker_up{hostname="box"} 1"#);
        feed(
            &mut m,
            0.0,
            r#"{"type":"worker-offline","hostname":"w@box","timestamp":2}"#,
        );
        m.expire(1e9);
        has(&m, r#"celery_worker_up{hostname="box"} 0"#);
    }

    #[test]
    fn generic_hostnames_merge_and_expire() {
        let mut m = Metrics::new(Config {
            generic_sent: true,
            generic_worker: true,
            ..config()
        });
        feed(&mut m, 100.0, SENT);
        feed(
            &mut m,
            100.0,
            &SENT
                .replace("gen1@web", "gen2@web2")
                .replace(r#""1""#, r#""2""#),
        );
        feed(&mut m, 105.0, SUCCEEDED);
        has(
            &m,
            r#"celery_task_sent_total{name="add",hostname="generic",queue_name="q"} 2"#,
        );
        has(
            &m,
            r#"celery_task_succeeded_total{name="add",hostname="generic",queue_name="q"} 1"#,
        );
        m.expire(115.0);
        has(
            &m,
            r#"celery_task_sent_total{name="add",hostname="generic",queue_name="q"} 2"#,
        );
        m.expire(116.0);
        lacks(&m, "generic");
    }

    #[test]
    fn task_memory_is_bounded() {
        let mut m = Metrics::new(config());
        for i in 0..1000 {
            feed(&mut m, 0.0, &SENT.replace(r#""1""#, &format!("\"{i}\"")));
        }
        assert_eq!(m.tasks.len(), 100);
        has(&m, "celery_exporter_tracked_tasks 100");
        has(
            &m,
            r#"celery_task_sent_total{name="add",hostname="web",queue_name="q"} 1000"#,
        );
    }

    #[test]
    fn prefix_static_labels_and_escaping() {
        let mut m = Metrics::new(Config {
            prefix: "x_".into(),
            static_labels: vec![("env".into(), "a\"b\\c\nd".into())],
            ..config()
        });
        feed(
            &mut m,
            0.0,
            r#"{"type":"worker-online","hostname":"w@box","timestamp":1}"#,
        );
        has(&m, r#"x_worker_up{hostname="box",env="a\"b\\c\nd"} 1"#);
        has(&m, r#"x_exporter_tracked_tasks{env="a\"b\\c\nd"} 0"#);
        lacks(&m, "celery_");
    }

    #[test]
    fn unknown_events_are_ignored() {
        let mut m = Metrics::new(config());
        for kind in ["task-custom", "worker-custom", "nonsense", "my-event"] {
            feed(
                &mut m,
                0.0,
                &format!(r#"{{"type":"{kind}","uuid":"1","hostname":"w@box"}}"#),
            );
        }
        lacks(&m, "box");
    }
}
