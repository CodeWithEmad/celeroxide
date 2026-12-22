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
const STARTED: &str = r#"{"type":"task-started","uuid":"1","hostname":"w@box","timestamp":103}"#;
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
