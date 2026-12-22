//! Turns Celery events into metrics. No I/O here, so everything is unit-testable.

mod event;
mod histogram;
mod render;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use lru::LruCache;

pub use event::Event;
use event::{exception_class, node_host, parse_eta};
use histogram::Histogram;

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
/// Workers send a heartbeat every 2 seconds by default.
const NODE_TIMEOUT: f64 = 10.0;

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
    /// Only RabbitMQ knows this.
    pub consumers: Option<u64>,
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
    /// When each worker process last sent an event, by our clock. Unlike `workers`, this
    /// tells processes on one host apart.
    nodes: BTreeMap<String, f64>,
    pub queues: BTreeMap<String, Queue>,
}

impl Metrics {
    pub fn new(config: Config) -> Self {
        Self {
            static_labels: render::labels(&config.static_labels),
            default_queue: config.default_queue.as_str().into(),
            unknown_name: "None".into(),
            generic: "generic".into(),
            tasks: LruCache::unbounded(),
            series: BTreeMap::new(),
            workers: BTreeMap::new(),
            nodes: BTreeMap::new(),
            queues: BTreeMap::new(),
            config,
        }
    }

    pub fn event(&mut self, event: &Event, now: f64) {
        match event.kind.split_once('-') {
            Some(("task", subject)) => self.task_event(subject, event, now),
            Some(("worker", subject)) => self.worker_event(subject, event, now),
            _ => {}
        }
    }

    fn worker_event(&mut self, subject: &str, event: &Event, now: f64) {
        let host = node_host(&event.hostname);
        match subject {
            "online" | "heartbeat" => {
                match self.nodes.get_mut(&*event.hostname) {
                    Some(seen) => *seen = now,
                    None => {
                        self.nodes.insert(event.hostname.to_string(), now);
                    }
                }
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
                self.nodes.remove(&*event.hostname);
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

    /// Worker processes that were alive within the last few heartbeats.
    pub fn live_nodes(&mut self, now: f64) -> BTreeSet<String> {
        self.nodes.retain(|_, seen| now - *seen < NODE_TIMEOUT);
        self.nodes.keys().cloned().collect()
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
