//! How kombu wraps a message in Redis: JSON with a base64 body.

use std::borrow::Cow;

use base64::{Engine, prelude::BASE64_STANDARD};
use serde::Deserialize;

use crate::broker::Result;

#[derive(Deserialize)]
pub struct Envelope<'a> {
    #[serde(borrow)]
    pub body: Cow<'a, str>,
    #[serde(default, rename = "content-type")]
    pub content_type: Option<Cow<'a, str>>,
    #[serde(default)]
    pub headers: Headers,
    #[serde(default)]
    properties: Properties,
}

#[derive(Deserialize, Default)]
pub struct Headers {
    pub ticket: Option<String>,
}

#[derive(Deserialize, Default)]
pub struct Properties {
    body_encoding: Option<String>,
}

impl<'a> Envelope<'a> {
    pub fn open(raw: &'a [u8]) -> Result<(Self, Cow<'a, [u8]>)> {
        let mut envelope: Self = serde_json::from_slice(raw)?;
        let body = std::mem::take(&mut envelope.body);
        let body = if envelope.properties.body_encoding.as_deref() == Some("base64") {
            Cow::Owned(BASE64_STANDARD.decode(&*body)?)
        } else {
            match body {
                Cow::Borrowed(b) => Cow::Borrowed(b.as_bytes()),
                Cow::Owned(b) => Cow::Owned(b.into_bytes()),
            }
        };
        Ok((envelope, body))
    }
}
