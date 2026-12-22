use std::collections::{BTreeSet, HashMap};

use super::Broker;
use super::messages::{Inquiry, parse_events};
use super::options::{Options, Tls};
use super::redis::Redis;

fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn broker(url: &str, options: &[(&str, &str)]) -> super::Result<Broker> {
    Broker::new(url, &map(options), &map(&[]))
}

#[test]
fn urls() {
    for (url, uri) in [
        ("redis://localhost", "redis://localhost"),
        ("redis://localhost:6379//", "redis://localhost:6379//"),
        ("redis://:s3cret@h:1/2", "redis://:**@h:1/2"),
        ("redis://me:s%40cret@h/2", "redis://me:**@h/2"),
        ("rediss://h/1?ssl_cert_reqs=CERT_NONE", "rediss://h/1"),
        (
            "redis://:a@h1/0; redis://:b@h2/0",
            "redis://:**@h1/0;redis://:**@h2/0",
        ),
        ("amqp://", ""),
        ("amqp://h", "amqp://h"),
        ("amqp://u:s3cret@h//", "amqp://u:**@h//"),
        (
            "pyamqp://u:s3cret@h/my%2Fvhost",
            "pyamqp://u:**@h/my%2Fvhost",
        ),
        ("amqps://h/v", "amqps://h/v"),
    ] {
        match broker(url, &[]) {
            Ok(b) => assert_eq!(b.uri, uri),
            Err(e) => assert_eq!(uri, "", "{url}: {e}"),
        }
    }
}

#[test]
fn bad_urls_fail_without_leaking_the_password() {
    for url in [
        "sqs://u:s3cret@h",
        "redis://u:s3cret@h/abc",
        "u:s3cret@h",
        "redis://u:s3cret@h:99999/0",
        "redis://u:s3cret@h/0;amqp://u:s3cret@h",
        "sentinel://u:s3cret@h/0",
        "amqps://u:s3cret@h/v?ssl_cert_reqs=none",
        "",
    ] {
        let error = broker(url, &[]).err().expect(url).to_string();
        assert!(!error.contains("s3cret"), "{error}");
    }
}

#[test]
fn redis_transport_options() {
    let redis = |options: &[(&str, &str)]| {
        let url = url::Url::parse("redis://h/3").unwrap();
        let tls = Tls::new(&url, &map(&[])).unwrap();
        Redis::new(vec![url], Options(&map(options)), tls)
    };
    let r = redis(&[]).unwrap();
    assert_eq!(r.fanout_prefix, "/3.");
    assert_eq!(
        r.priority_suffixes,
        ["", "\x06\x163", "\x06\x166", "\x06\x169"]
    );

    let r = redis(&[
        ("fanout_prefix", "False"),
        ("fanout_patterns", "false"),
        ("global_keyprefix", "app:"),
        ("priority_steps", "[0,1]"),
        ("sep", ":"),
        ("visibility_timeout", "18000"),
    ])
    .unwrap();
    assert_eq!((&*r.fanout_prefix, &*r.key_prefix), ("", "app:"));
    assert!(!r.fanout_patterns);
    assert_eq!(r.priority_suffixes, ["", ":1"]);
    assert!(redis(&[("priority_steps", "3")]).is_err());
    assert!(redis(&[("priority_steps", "[]")]).is_err());
}

#[test]
fn single_and_batched_events() {
    let count =
        |body: &str| parse_events(Some("application/json"), body.as_bytes()).map(|e| e.len());
    assert_eq!(count(r#"{"type":"worker-online"}"#).unwrap(), 1);
    assert_eq!(count(r#"[{"type":"a"},{"type":"b"}]"#).unwrap(), 2);
    assert!(count("not json").is_err());
    assert!(parse_events(Some("application/x-python-serialize"), b"{}").is_err());
}

#[test]
fn replies_are_tallied_per_queue() {
    let mut inquiry = Inquiry::new();
    let [(_, stats), (_, queues)] = inquiry.questions().map(|(m, t)| (m, t.to_owned()));
    let known: BTreeSet<String> = ["idle".into()].into();
    let nodes: BTreeSet<String> = ["a@h".into(), "b@h".into()].into();
    for (ticket, body) in [
        (&stats, r#"{"a@h":{"pool":{"processes":[1,2]}}}"#),
        (&queues, r#"{"a@h":[{"name":"q"},{"name":"r"}]}"#),
        (&stats, r#"{"b@h":{"pool":{}}}"#),
    ] {
        assert!(inquiry.answer(Some(ticket), body.as_bytes()).unwrap());
        assert!(!inquiry.has_answers_from(&nodes));
    }
    assert!(!inquiry.answer(Some("old"), b"{}").unwrap());
    assert!(
        inquiry
            .answer(Some(&queues), br#"{"b@h":[{"name":"q"}]}"#)
            .unwrap()
    );
    assert!(inquiry.has_answers_from(&nodes));

    let tally = inquiry.tally(&known);
    let counts: Vec<_> = tally
        .iter()
        .map(|(n, q)| (&**n, q.workers, q.processes))
        .collect();
    assert_eq!(counts, [("idle", 0, 0), ("q", 2, 2), ("r", 1, 2)]);
}
