//! Reading what Celery sends.

use std::borrow::Cow;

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

/// `worker1@host` and `gen531@host` both become `host`, to keep PIDs out of labels.
pub fn node_host(node: &str) -> &str {
    node.split_once('@').map_or(node, |(_, host)| host)
}

/// `ValueError('boom')` becomes `ValueError`.
pub fn exception_class(repr: &str) -> &str {
    match repr.split_once('(') {
        Some((class, _))
            if !class.is_empty() && class.chars().all(|c| c.is_alphanumeric() || c == '_') =>
        {
            class
        }
        _ => "UnknownException",
    }
}

pub fn parse_eta(eta: &str) -> Option<f64> {
    let timestamp = eta
        .parse::<jiff::Timestamp>()
        // No offset: Celery writes these in UTC.
        .or_else(|_| format!("{eta}Z").parse::<jiff::Timestamp>());
    Some(timestamp.ok()?.as_microsecond() as f64 / 1e6)
}
