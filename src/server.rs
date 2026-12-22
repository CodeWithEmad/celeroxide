//! The HTTP side: `/metrics` and `/health`.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use tiny_http::{Header, Request, Response, Server};

use crate::broker::{Broker, Result, now};
use crate::lock;
use crate::metrics::Metrics;
use crate::{debug, error};

/// What the event loop and the HTTP server share.
pub struct App {
    pub broker: Broker,
    pub metrics: Mutex<Metrics>,
    /// Reported even when no worker consumes them.
    known_queues: Mutex<BTreeSet<String>>,
    last_scrape_failed: Mutex<bool>,
}

impl App {
    pub fn new(broker: Broker, metrics: Metrics, queues: Vec<String>) -> Self {
        Self {
            broker,
            metrics: Mutex::new(metrics),
            known_queues: Mutex::new(queues.into_iter().filter(|q| !q.is_empty()).collect()),
            last_scrape_failed: Mutex::new(false),
        }
    }

    /// Answer requests in the background.
    pub fn serve(self: &Arc<Self>, server: Server) {
        let server = Arc::new(server);
        // Enough threads that slow scrapes, say from two Prometheus replicas, can't fail the
        // health check.
        for _ in 0..4 {
            let (server, app) = (server.clone(), self.clone());
            std::thread::spawn(move || {
                for request in server.incoming_requests() {
                    app.respond(request);
                }
            });
        }
    }

    fn scrape(&self) -> Result<String> {
        let result = self.collect();
        *lock(&self.last_scrape_failed) = result.is_err();
        if let Err(e) = &result {
            error!("Failed to scrape metrics: {e}");
        }
        result
    }

    fn collect(&self) -> Result<String> {
        let mut known = lock(&self.known_queues);
        let nodes = lock(&self.metrics).live_nodes(now());
        let queues = self.broker.inspect(&known, nodes)?;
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
