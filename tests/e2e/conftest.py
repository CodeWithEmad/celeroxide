import json
import os
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import pytest
import redis
from prometheus_client.parser import text_string_to_metric_families

HERE = Path(__file__).parent
BINARY = os.environ.get("CELERY_STALK", HERE.parents[1] / "target/release/celery-stalk")
REDIS_IMAGE = os.environ.get("REDIS_IMAGE", "redis:7-alpine")
RABBITMQ_IMAGE = os.environ.get("RABBITMQ_IMAGE", "rabbitmq:4-alpine")
ORIGINAL = "prometheus-exporter-celery @ git+https://github.com/danihodovic/celery-exporter@8c89419"
# kombu 5.7 imports packaging without declaring it.
UV = ["uv", "run", "--quiet", "--no-project", "--python", "3.13", "--with", "packaging"]


def eventually(check, timeout=20.0, interval=0.2, process=None):
    """Return the first truthy result. An exception counts as 'not yet'.

    Give up at once if `process`, which the check depends on, has died.
    """
    deadline = time.monotonic() + timeout
    while True:
        try:
            result, error = check(), None
        except Exception as e:  # noqa: BLE001
            result, error = None, e
        if result:
            return result
        if process and process.poll() is not None:
            raise AssertionError(f"exited: {process.log.read_text()[-3000:]}")
        if time.monotonic() > deadline:
            raise AssertionError(f"still {result!r} after {timeout}s") from error
        time.sleep(interval)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def make_certificates(directory):
    """A CA (ca.pem) and a certificate for 127.0.0.1 signed by it (r.pem, r.key)."""
    directory.mkdir()

    def openssl(*args):
        subprocess.run(["openssl", *args], check=True, capture_output=True, cwd=directory)

    new = ("-newkey", "rsa:2048", "-nodes")
    openssl(
        *("req", "-x509", *new, "-days", "2", "-subj", "/CN=ca", "-keyout", "ca.key"),
        *("-out", "ca.pem", "-addext", "keyUsage=critical,keyCertSign"),
    )
    (directory / "ext").write_text("subjectAltName=IP:127.0.0.1")
    openssl("req", *new, "-subj", "/CN=r", "-keyout", "r.key", "-out", "r.csr")
    openssl(
        *("x509", "-req", "-in", "r.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-days", "2"),
        *("-CAcreateserial", "-extfile", "ext", "-out", "r.pem"),
    )
    for f in directory.iterdir():
        f.chmod(0o644)
    return directory


class Exporter:
    def __init__(self, process, port, log):
        self.process, self.port, self.log = process, port, log

    def get(self, path="/metrics"):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=15) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()

    def samples(self):
        status, body = self.get()
        assert status == 200, body
        return {
            (s.name, tuple(sorted(s.labels.items()))): s.value
            for family in text_string_to_metric_families(body)
            for s in family.samples
        }

    def value(self, name, /, **labels):
        """Sum of every sample that has these labels, or None if there is none."""
        found = [
            v
            for (n, ls), v in self.samples().items()
            if n == name and labels.items() <= dict(ls).items()
        ]
        return sum(found) if found else None


@pytest.fixture
def spawn(tmp_path):
    """Start processes that never outlive the test."""
    running = []

    def start(command, **env):
        log = tmp_path / f"{len(running)}.log"
        process = subprocess.Popen(
            [str(c) for c in command],
            env={**os.environ, "PYTHONPATH": str(HERE), **env},
            cwd=tmp_path,
            stdout=log.open("w"),
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        process.log = log
        running.append(process)
        return process

    yield start
    for process in running:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
        print(f"--- {process.args[:9]}\n{process.log.read_text()[-3000:]}")


def docker(*args):
    result = subprocess.run(["docker", *map(str, args)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    return result.stdout


@pytest.fixture(scope="session")
def _shared_containers():
    names = []
    yield names
    if names:
        docker("rm", "-f", *names)


@pytest.fixture
def _containers():
    names = []
    yield names
    if names:
        docker("rm", "-f", *names)


@pytest.fixture
def broker(_containers):
    """Start a throwaway Redis. Returns a function so tests can pass server arguments."""

    def start(*args, mount=None):
        name, port = f"celery-stalk-e2e-{uuid.uuid4().hex[:8]}", free_port()
        volume = ["-v", f"{mount}:/certs:ro"] if mount else []
        _containers.append(name)
        docker(
            *("run", "-d", "--name", name, "-p", f"127.0.0.1:{port}:6379"),
            *(*volume, REDIS_IMAGE, "redis-server", "--save", "", *args),
        )
        if not args:
            eventually(lambda: redis.Redis(port=port).ping())
        return name, port

    return start


def start_rabbitmq(containers, *options):
    """Returns (container, port). Takes some seconds to boot, so share it if possible."""
    name, port = f"celery-stalk-e2e-{uuid.uuid4().hex[:8]}", free_port()
    containers.append(name)
    docker("run", "-d", "--name", name, "-p", f"127.0.0.1:{port}:5672", *options, RABBITMQ_IMAGE)
    # Not `rabbitmqctl await_startup`: run too early, it breaks the boot by creating the
    # Erlang cookie as root.
    eventually(lambda: "Server startup complete" in docker("logs", name), 60)
    return name, port


@pytest.fixture
def own_rabbitmq(_containers):
    return lambda *options: start_rabbitmq(_containers, *options)


@pytest.fixture
def rabbitmq(_shared_containers):
    """URL of a fresh vhost, on a RabbitMQ that other tests use too."""
    if not hasattr(start_rabbitmq, "shared"):
        start_rabbitmq.shared = start_rabbitmq(_shared_containers)
    name, port = start_rabbitmq.shared
    # A slash and an @ to prove that both are decoded.
    vhost, password = f"team/{uuid.uuid4().hex[:8]}", "p@ss"
    ctl = ("exec", name, "rabbitmqctl", "-q")
    docker(*ctl, "add_vhost", vhost)
    if "shop" not in docker(*ctl, "list_users"):
        docker(*ctl, "add_user", "shop", password)
    docker(*ctl, "set_permissions", "-p", vhost, "shop", ".*", ".*", ".*")
    return f"amqp://shop:p%40ss@127.0.0.1:{port}/{vhost.replace('/', '%2F')}"


@pytest.fixture
def sentinel(_containers):
    """A Redis master and replica with a sentinel. Returns (url, master, ports)."""
    ports = [free_port() for _ in range(3)]
    master, replica, watcher = ports

    def run(port, command):
        name = f"celery-stalk-e2e-{uuid.uuid4().hex[:8]}"
        _containers.append(name)
        # Sentinel hands out addresses, so they have to be valid outside of Docker too.
        docker("run", "-d", "--name", name, "--network", "host", REDIS_IMAGE, "sh", "-c", command)
        eventually(lambda: redis.Redis(port=port).ping())
        return name

    server = "redis-server --bind 127.0.0.1 --save '' --port"
    name = run(master, f"{server} {master}")
    run(replica, f"{server} {replica} --replicaof 127.0.0.1 {master}")
    config = (
        f"port {watcher}\\nbind 127.0.0.1\\nsentinel monitor jobs 127.0.0.1 {master} 1\\n"
        "sentinel down-after-milliseconds jobs 1000\\nsentinel failover-timeout jobs 5000\\n"
    )
    run(watcher, f"printf '{config}' > /tmp/s.conf && redis-server /tmp/s.conf --sentinel")
    eventually(lambda: redis.Redis(port=watcher).sentinel_slaves("jobs"))
    # One refuses connections and one never answers. Neither must matter.
    dead = f"sentinel://127.0.0.1:{free_port()}/0;sentinel://192.0.2.1:26379/0"
    return f"{dead};sentinel://127.0.0.1:{watcher}/0", name, ports


@pytest.fixture
def stalk(spawn):
    def start(url, *args, wait=True, **env):
        port = free_port()
        command = [BINARY, "--broker-url", url, "--host", "127.0.0.1", "--port", port, *args]
        process = spawn(command, **env)
        exporter = Exporter(process, port, process.log)
        if wait:
            ready = "Listening for events"
            eventually(lambda: ready in process.log.read_text(), 10, process=process)
        return exporter

    return start


@pytest.fixture
def original(spawn):
    def start(url, *args):
        port = free_port()
        code = "from src.cli import cli; cli(auto_envvar_prefix='CE')"
        process = spawn(
            [*UV, "--with", ORIGINAL, "python", "-c", code]
            + ["--broker-url", url, "--host", "127.0.0.1", "--port", port, *args]
        )
        exporter = Exporter(process, port, process.log)
        eventually(lambda: exporter.get("/health")[0] == 200, 60, process=process)
        return exporter

    return start


@pytest.fixture
def worker(spawn):
    def start(url, name="w1@box1", *args, celery="celery[redis]", options=None, ssl=None):
        process = spawn(
            [*UV, "--with", celery, "celery", "-A", "app", "worker", "-n", name]
            + ["-c", "2", "-l", "INFO", *args],
            BROKER_URL=url,
            TRANSPORT_OPTIONS=json.dumps(options or {}),
            SSL_OPTIONS=json.dumps(ssl),
        )
        eventually(lambda: " ready." in process.log.read_text(), 60, process=process)
        return process

    return start


@pytest.fixture
def client(spawn):
    """Run code against the app, the way a web server would send tasks."""

    def run(url, code="app.workload()", celery="celery[redis]", options=None, ssl=None):
        process = spawn(
            [*UV, "--with", celery, "python", "-c", f"import app; {code}"],
            BROKER_URL=url,
            TRANSPORT_OPTIONS=json.dumps(options or {}),
            SSL_OPTIONS=json.dumps(ssl),
        )
        assert process.wait(60) == 0, process.log.read_text()

    return run
