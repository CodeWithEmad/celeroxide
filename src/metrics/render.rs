//! The Prometheus text format.

use std::fmt::Write;

use super::{COUNTERS, Histogram, Labels, Metrics, Queue, Series};

impl Metrics {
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

        type Get = fn(&Queue) -> Option<u64>;
        let gauges: [(&str, &str, Get); 4] = [
            (
                "queue_length",
                "The number of message in broker queue.",
                |q| Some(q.length),
            ),
            (
                "active_consumer_count",
                "The number of active consumer in broker queue.",
                |q| q.consumers,
            ),
            (
                "active_worker_count",
                "The number of active workers in broker queue.",
                |q| Some(q.workers),
            ),
            (
                "active_process_count",
                "The number of active processes in broker queue.",
                |q| Some(q.processes),
            ),
        ];
        for (metric, help, get) in gauges {
            self.family(&mut out, metric, "gauge", help);
            for (name, queue) in &self.queues {
                if let Some(value) = get(queue) {
                    self.sample(&mut out, metric, "queue_name", name, value);
                }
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

/// `,key="value"` for each label.
pub fn labels(pairs: &[(String, String)]) -> String {
    let mut out = String::new();
    for (key, value) in pairs {
        label(&mut out, key, value);
    }
    out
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
