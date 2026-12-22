//! Celery's event and remote control messages, without the framing of each broker.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use super::{REPLY_PIDBOX, Result, nanos};
use crate::metrics::{Event, Queue};

/// The two questions a scrape asks, and the answers so far, keyed by worker name.
pub struct Inquiry {
    stats_ticket: String,
    queues_ticket: String,
    pub stats: BTreeMap<String, Value>,
    pub queues: BTreeMap<String, Value>,
}

impl Inquiry {
    pub fn new() -> Self {
        let id = nanos();
        Self {
            stats_ticket: format!("{id:x}-s"),
            queues_ticket: format!("{id:x}-q"),
            stats: BTreeMap::new(),
            queues: BTreeMap::new(),
        }
    }

    /// `(method, ticket)` of the commands to broadcast.
    pub fn questions(&self) -> [(&'static str, &str); 2] {
        [
            ("stats", &self.stats_ticket),
            ("active_queues", &self.queues_ticket),
        ]
    }

    /// Returns false for a late answer to an earlier scrape.
    pub fn answer(&mut self, ticket: Option<&str>, body: &[u8]) -> Result<bool> {
        let target = match ticket {
            Some(t) if t == self.stats_ticket => &mut self.stats,
            Some(t) if t == self.queues_ticket => &mut self.queues,
            _ => return Ok(false),
        };
        target.append(&mut serde_json::from_slice(body)?);
        Ok(true)
    }

    pub fn has_answers_from(&self, nodes: &BTreeSet<String>) -> bool {
        nodes
            .iter()
            .all(|n| self.stats.contains_key(n) && self.queues.contains_key(n))
    }

    /// Worker and process counts per queue. The rest of `Queue` is up to the transport.
    pub fn tally(&self, known: &BTreeSet<String>) -> BTreeMap<String, Queue> {
        let mut queues: BTreeMap<String, Queue> = known
            .iter()
            .map(|name| (name.clone(), Queue::default()))
            .collect();
        for (worker, consumed) in &self.queues {
            let processes = self
                .stats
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
        queues
    }
}

/// The body of a remote control command. `reply` is where to send answers, and a ticket.
pub fn command(method: &str, reply: Option<(&str, &str)>) -> String {
    let mut body = json!({
        "method": method, "arguments": {}, "destination": null, "pattern": null, "matcher": null,
    });
    if let Some((id, ticket)) = reply {
        body["ticket"] = json!(ticket);
        body["reply_to"] = json!({"exchange": REPLY_PIDBOX, "routing_key": id});
    }
    body.to_string()
}

/// Workers batch task events into a list. Everything else is a single object.
pub fn parse_events<'a>(content_type: Option<&str>, body: &'a [u8]) -> Result<Vec<Event<'a>>> {
    if let Some(other) = content_type.filter(|t| *t != "application/json") {
        return Err(format!("content type {other} is not supported").into());
    }
    Ok(if body.first() == Some(&b'[') {
        serde_json::from_slice(body)?
    } else {
        vec![serde_json::from_slice(body)?]
    })
}

/// Logs the first undecodable event as a warning, and the rest only for debugging.
#[derive(Default)]
pub struct BadEvents(bool);

impl BadEvents {
    pub fn log(&mut self, error: impl std::fmt::Display) {
        if !self.0 {
            crate::warn!("Skipping events that can't be decoded: {error}");
            self.0 = true;
        }
        crate::debug!("Can't decode event: {error}");
    }
}
