"""RabbitMQ specifics. What both brokers share is covered by the parity test."""

import time

from conftest import docker, eventually, make_certificates


def test_scrape_is_fast_and_notices_new_workers(rabbitmq, celeroxide, worker):
    exporter = celeroxide(rabbitmq)
    first = worker(rabbitmq)
    eventually(lambda: exporter.value("celery_active_worker_count", queue_name="celery") == 1)
    worker(rabbitmq, "w2@box1")  # The same host, so only the node name tells them apart.
    eventually(lambda: exporter.value("celery_active_worker_count", queue_name="celery") == 2, 5)

    start = time.monotonic()
    for _ in range(10):
        assert exporter.value("celery_active_process_count", queue_name="celery") == 4
    assert (time.monotonic() - start) / 10 < 0.5

    first.terminate()
    eventually(lambda: exporter.value("celery_active_worker_count", queue_name="celery") == 1)
    start = time.monotonic()
    assert exporter.value("celery_active_worker_count", queue_name="celery") == 1
    assert time.monotonic() - start < 0.5


def test_survives_freeze_and_restart(own_rabbitmq, celeroxide, worker, client):
    name, port = own_rabbitmq()
    url = f"amqp://127.0.0.1:{port}"
    exporter = celeroxide(url, "--retry-interval", "1", "-Q", "celery")
    assert exporter.get()[0] == 200
    docker("pause", name)
    assert exporter.get("/health")[0] == 500
    docker("unpause", name)
    eventually(lambda: exporter.get("/health")[0] == 200)

    docker("restart", "-t", "5", name)
    eventually(lambda: exporter.get("/health")[0] == 200, 60)
    worker(url)
    client(url, "app.add.delay(1, 1)")
    eventually(lambda: exporter.value("celery_task_succeeded_total", name="add") == 1, 60)


def test_exits_when_the_broker_is_gone_and_retry_is_off(own_rabbitmq, celeroxide):
    name, port = own_rabbitmq()
    exporter = celeroxide(f"amqp://127.0.0.1:{port}")
    docker("kill", name)
    assert exporter.process.wait(10) == 1


def test_password_stays_out_of_the_log(rabbitmq, celeroxide):
    exporter = celeroxide(rabbitmq)
    assert exporter.get("/health")[0] == 200
    refused = celeroxide(rabbitmq.replace("p%40ss", "wr0ng"), "--log-level", "DEBUG", wait=False)
    assert refused.process.wait(15) == 1
    output = refused.process.log.read_text() + exporter.process.log.read_text()
    output += exporter.get("/health")[1]
    assert "ACCESS" in output.upper()  # It does say why.
    for secret in ("wr0ng", "p%40ss", "p@ss"):
        assert secret not in output


def test_tls_with_client_certificate(own_rabbitmq, celeroxide, worker, client, tmp_path):
    certs = make_certificates(tmp_path / "certs")
    (certs / "rabbitmq.conf").write_text(
        "listeners.tcp = none\nlisteners.ssl.default = 5672\n"
        "ssl_options.cacertfile = /certs/ca.pem\nssl_options.certfile = /certs/r.pem\n"
        "ssl_options.keyfile = /certs/r.key\nssl_options.verify = verify_peer\n"
        "ssl_options.fail_if_no_peer_cert = true\nloopback_users = none\n"
    )
    _, port = own_rabbitmq(
        *("-v", f"{certs}:/certs:ro"),
        *("-v", f"{certs}/rabbitmq.conf:/etc/rabbitmq/conf.d/90-tls.conf:ro"),
    )
    url = f"amqps://127.0.0.1:{port}"
    options = {
        "ca_certs": str(certs / "ca.pem"),
        "certfile": str(certs / "r.pem"),
        "keyfile": str(certs / "r.key"),
    }
    flags = [f for k, v in options.items() for f in ("--broker-ssl-option", f"{k}={v}")]
    exporter = celeroxide(url, *flags)
    worker(url, ssl=options)
    client(url, "app.add.delay(1, 1)", ssl=options)
    eventually(lambda: exporter.value("celery_task_succeeded_total", name="add") == 1)

    assert celeroxide(url, *flags[2:], wait=False).process.wait(15) == 1  # Unknown CA.
