"""What happens around the happy path: crashes, restarts, TLS, stuck workers."""

import json
import os
import signal
import subprocess
import time

import redis
from conftest import eventually


def heartbeat(port, host="box", channel="/0.celeryev/worker.heartbeat", **message):
    """Publish an event exactly as kombu frames it, without needing a worker."""
    event = {"type": "worker-heartbeat", "hostname": f"w@{host}", "timestamp": time.time()}
    message = {
        "body": json.dumps(event),
        "content-type": "application/json",
        "properties": {},
        **message,
    }
    return redis.Redis(port=port).publish(channel, json.dumps(message))


def test_scrape_is_fast_and_leaves_nothing_behind(broker, stalk, worker):
    _, port = broker()
    url = f"redis://127.0.0.1:{port}/0"
    worker(url)
    worker(url, "w2@box2")
    exporter = stalk(url)
    eventually(lambda: exporter.value("celery_active_worker_count", queue_name="celery") == 2)

    start = time.monotonic()
    for _ in range(10):
        assert exporter.value("celery_active_process_count", queue_name="celery") == 4
    # The original needs over 2 seconds for each of these.
    assert (time.monotonic() - start) / 10 < 0.5

    keys = [k.decode() for k in redis.Redis(port=port).scan_iter("*")]
    assert not [k for k in keys if "reply" in k or "stalk" in k], keys


def test_stuck_worker_does_not_block_the_scrape(broker, stalk, worker, client):
    _, port = broker()
    url = f"redis://127.0.0.1:{port}/0"
    exporter = stalk(url, "-Q", "celery")
    process = worker(url, "w1@box1", "-P", "solo")
    eventually(lambda: exporter.value("celery_active_worker_count", queue_name="celery") == 1)
    client(url, "app.sleep.delay(30); app.add.delay(1, 1)")
    eventually(lambda: "Task sleep" in process.log.read_text())
    start = time.monotonic()
    assert exporter.value("celery_queue_length", queue_name="celery") is not None
    assert time.monotonic() - start < 3


def test_killed_worker_goes_down_then_disappears(broker, stalk, worker, client):
    _, port = broker()
    url = f"redis://127.0.0.1:{port}/0"
    exporter = stalk(url, "--worker-timeout", "4", "--purge-offline-worker-metrics", "9")
    process = worker(url)
    client(url, "app.add.delay(1, 1)")
    eventually(lambda: exporter.value("celery_task_succeeded_total", hostname="box1") == 1)
    assert exporter.value("celery_worker_up", hostname="box1") == 1

    os.killpg(process.pid, signal.SIGKILL)
    eventually(lambda: exporter.value("celery_worker_up", hostname="box1") == 0)
    assert exporter.value("celery_task_succeeded_total", hostname="box1") == 1
    eventually(lambda: not [k for k in exporter.samples() if ("hostname", "box1") in k[1]])
    # A queue without workers is the one you want to know the length of.
    assert exporter.value("celery_active_worker_count", queue_name="celery") == 0
    client(url, "app.add.delay(1, 1)")
    assert exporter.value("celery_queue_length", queue_name="celery") == 1


def test_clean_shutdown_is_seen_at_once(broker, stalk, worker):
    _, port = broker()
    url = f"redis://127.0.0.1:{port}/0"
    exporter = stalk(url)
    process = worker(url)
    eventually(lambda: exporter.value("celery_worker_up", hostname="box1") == 1)
    os.killpg(process.pid, signal.SIGTERM)
    eventually(lambda: exporter.value("celery_worker_up", hostname="box1") == 0)


def test_queue_length_counts_every_priority(broker, stalk, client):
    _, port = broker()
    url = f"redis://127.0.0.1:{port}/0"
    exporter = stalk(url, "-Q", "celery,emails")
    client(url, "[app.add.apply_async((1, 1), priority=p) for p in (0, 3, 6, 9, 9)]")
    assert exporter.value("celery_queue_length", queue_name="celery") == 5
    assert exporter.value("celery_queue_length", queue_name="emails") == 0


def test_global_keyprefix(broker, stalk, worker, client):
    _, port = broker()
    url = f"redis://127.0.0.1:{port}/2"
    options = {"global_keyprefix": "shop:"}
    exporter = stalk(url, "--broker-transport-option", "global_keyprefix=shop:")
    worker(url, options=options)
    client(url, "app.add.delay(1, 1)", options=options)
    eventually(lambda: exporter.value("celery_task_succeeded_total", name="add") == 1)
    assert exporter.value("celery_active_process_count", queue_name="celery") == 2


def test_survives_a_broker_restart(broker, stalk):
    name, port = broker()
    exporter = stalk(f"redis://127.0.0.1:{port}/0", "--retry-interval", "1", "-Q", "celery")
    assert heartbeat(port) == 1
    eventually(lambda: exporter.value("celery_worker_up", hostname="box") == 1)

    subprocess.run(["docker", "pause", name], check=True, capture_output=True)
    # A frozen broker accepts connections but never answers.
    assert exporter.get("/health")[0] == 500
    subprocess.run(["docker", "unpause", name], check=True, capture_output=True)
    eventually(lambda: exporter.get("/health")[0] == 200)

    subprocess.run(["docker", "restart", "-t", "1", name], check=True, capture_output=True)
    eventually(lambda: heartbeat(port, "after-restart") == 1)
    eventually(lambda: exporter.value("celery_worker_up", hostname="after-restart") == 1)
    assert exporter.value("celery_worker_up", hostname="box") == 1
    assert exporter.get("/health")[0] == 200


def test_exits_when_the_broker_is_gone_and_retry_is_off(broker, stalk):
    name, port = broker()
    exporter = stalk(f"redis://127.0.0.1:{port}/0")
    subprocess.run(["docker", "kill", name], check=True, capture_output=True)
    assert exporter.process.wait(10) == 1


def test_still_listening_after_a_quiet_period(broker, stalk):
    _, port = broker()
    exporter = stalk(f"redis://127.0.0.1:{port}/0")
    time.sleep(28)  # Longer than the idle ping interval.
    assert heartbeat(port) == 1
    eventually(lambda: exporter.value("celery_worker_up", hostname="box") == 1)
    assert "Lost the broker" not in exporter.log.read_text()


def test_survives_being_paused(broker, stalk):
    _, port = broker()
    exporter = stalk(f"redis://127.0.0.1:{port}/0")
    os.kill(exporter.process.pid, signal.SIGSTOP)
    heartbeat(port)
    os.kill(exporter.process.pid, signal.SIGCONT)
    eventually(lambda: exporter.value("celery_worker_up", hostname="box") == 1)
    assert "Lost the broker" not in exporter.log.read_text()


def test_bad_messages_are_skipped(broker, stalk):
    _, port = broker()
    exporter = stalk(f"redis://127.0.0.1:{port}/0")
    redis.Redis(port=port).publish("/0.celeryev/x", b"\xff\x00 not json")
    heartbeat(port, "pickled", **{"content-type": "application/x-python-serialize"})
    heartbeat(port, "bad-base64", properties={"body_encoding": "base64"}, body="!!")
    heartbeat(port, "good")
    eventually(lambda: exporter.value("celery_worker_up", hostname="good") == 1)
    assert exporter.value("celery_worker_up") == 1


def test_tls_password_and_client_certificate(broker, stalk, worker, client, tmp_path):
    certs = tmp_path / "certs"
    certs.mkdir()

    def openssl(*args):
        subprocess.run(["openssl", *args], check=True, capture_output=True, cwd=certs)

    openssl(
        *("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=ca"),
        *("-keyout", "ca.key", "-out", "ca.pem", "-addext", "keyUsage=critical,keyCertSign"),
    )
    (certs / "ext").write_text("subjectAltName=IP:127.0.0.1")
    openssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=r", "-keyout", "r.key", "-out", "r.csr")
    openssl(
        *("x509", "-req", "-in", "r.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-days", "2"),
        *("-CAcreateserial", "-extfile", "ext", "-out", "r.pem"),
    )
    for f in certs.iterdir():
        f.chmod(0o644)

    _, port = broker(
        *("--port", "0", "--tls-port", "6379", "--requirepass", "p@ss"),
        *("--tls-cert-file", "/certs/r.pem", "--tls-key-file", "/certs/r.key"),
        *("--tls-ca-cert-file", "/certs/ca.pem"),
        mount=certs,
    )
    url = f"rediss://:p%40ss@127.0.0.1:{port}/0"
    options = {
        "ssl_ca_certs": str(certs / "ca.pem"),
        "ssl_certfile": str(certs / "r.pem"),
        "ssl_keyfile": str(certs / "r.key"),
    }
    time.sleep(1)
    flags = [f for k, v in options.items() for f in ("--broker-ssl-option", f"{k}={v}")]
    exporter = stalk(url, *flags)
    worker(url, ssl=options)
    client(url, "app.add.delay(1, 1)", ssl=options)
    eventually(lambda: exporter.value("celery_task_succeeded_total", name="add") == 1)
    assert "p%40ss" not in exporter.log.read_text() + exporter.get("/health")[1]

    # An unknown CA must be refused, unless verification is turned off.
    keys = flags[2:]
    refused = stalk(url, *keys, wait=False)
    assert refused.process.wait(10) == 1
    stalk(url + "?ssl_cert_reqs=CERT_NONE", *keys)


def test_configured_by_environment_like_the_helm_chart_does(spawn, broker):
    from conftest import BINARY, Exporter, free_port

    _, port = broker()
    http = free_port()
    process = spawn(
        [BINARY],
        CE_BROKER_URL=f"redis://127.0.0.1:{port}/0",
        CE_PORT=str(http),
        CE_STATIC_LABEL="env=prod team=core",
        CE_QUEUES="a,b",
        CE_GENERIC_HOSTNAME_TASK_SENT_METRIC="true",
        CE_GENERIC_HOSTNAME_WORKER_TASK_METRIC="false",
        CE_BROKER_TRANSPORT_OPTION="visibility_timeout=1 socket_timeout=2",
        CE_LOG_LEVEL="WARNING",
    )
    exporter = Exporter(process, http, process.log)
    eventually(lambda: exporter.value("celery_queue_length", env="prod", team="core") == 0)
    assert exporter.get("/")[0] == 200
    assert exporter.get("/nope")[0] == 404
    os.kill(process.pid, signal.SIGTERM)
    assert process.wait(5) == 0
    assert process.log.read_text() == ""


def test_queue_wait_across_time_zones(broker, stalk, worker, client, monkeypatch):
    _, port = broker()
    url = f"redis://127.0.0.1:{port}/0"
    exporter = stalk(url)
    monkeypatch.setenv("TZ", "UTC")
    worker(url)
    monkeypatch.setenv("TZ", "Asia/Tokyo")
    client(url, "app.add.delay(1, 1)")
    eventually(lambda: exporter.value("celery_task_queue_wait_time_count", name="add") == 1)
    assert exporter.value("celery_task_queue_wait_time_sum", name="add") < 5
