# /// script
# requires-python = ">=3.11"
# dependencies = ["redis>=5"]
# ///
"""Compare celery-stalk with the original celery-exporter. Takes about a minute.

    cargo build --release && uv run bench/run.py

First, real Celery workers run real tasks while every event they publish is recorded,
and both exporters are scraped with those workers live. Then that recording is replayed
to one exporter at a time, each against a fresh Redis.

Throughput is measured by freezing the exporter, queueing every event in its Redis
connection, then letting it go: the publisher's speed doesn't matter.
"""

import base64
import json
import os
import signal
import socket
import statistics
import subprocess
import sys
import time
import urllib.request
import uuid
from pathlib import Path

import redis

ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / "target" / "bench"
ORIGINAL = "prometheus-exporter-celery @ git+https://github.com/danihodovic/celery-exporter@8c89419"
TASKS = int(os.environ.get("TASKS", 20_000))
WORKERS = 2
ROUNDS = 3
TICK = os.sysconf("SC_CLK_TCK")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_redis():
    name, port = f"celery-stalk-bench-{uuid.uuid4().hex[:8]}", free_port()
    subprocess.run(
        ["docker", "run", "-d", "--rm", "--name", name, "-p", f"127.0.0.1:{port}:6379"]
        + ["redis:7-alpine", "redis-server", "--save", ""]
        # Let the whole backlog queue up instead of dropping the subscriber.
        + ["--client-output-buffer-limit", "pubsub 0 0 0"],
        check=True,
        capture_output=True,
    )
    broker = redis.Redis(port=port)
    while True:
        try:
            broker.ping()
            return name, port, broker
        except redis.ConnectionError:
            time.sleep(0.05)


def stop_redis(name):
    subprocess.run(["docker", "rm", "-f", name], capture_output=True, check=False)


def start_exporter(command, port):
    http = free_port()
    log = (WORK / "exporter.log").open("w")
    process = subprocess.Popen(
        [*command, "--broker-url", f"redis://127.0.0.1:{port}/0"]
        + ["--host", "127.0.0.1", "--port", str(http)],
        stdout=log,
        stderr=subprocess.STDOUT,
        cwd=WORK,
    )
    return process, http


def task_events(message):
    """How many task events a recorded message holds."""
    body = json.loads(base64.b64decode(json.loads(message)["body"]))
    events = body if isinstance(body, list) else [body]
    return sum(e["type"].startswith("task-") for e in events)


def record_and_scrape(python, commands):
    """Run real tasks on real Celery workers.

    Returns every event message they published, and scrape times against those workers.
    """
    name, port, broker = start_redis()
    env = {
        **os.environ,
        "BROKER_URL": f"redis://127.0.0.1:{port}/0",
        "PYTHONPATH": str(ROOT / "tests" / "e2e"),
    }
    processes = []
    try:
        pubsub = broker.pubsub()
        pubsub.psubscribe("/0.celeryev/*")
        for i in range(WORKERS):
            worker = [python, "-m", "celery", "-A", "app", "worker", "-c", "2", "-l", "ERROR"]
            log = (WORK / f"worker{i}.log").open("w")
            processes.append(
                subprocess.Popen(
                    [*worker, "-n", f"w{i}@worker-{i}"],
                    env=env,
                    cwd=WORK,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
            )
        while broker.pubsub_numsub("/0.celery.pidbox")[0][1] + broker.pubsub_numpat() <= WORKERS:
            time.sleep(0.1)
        time.sleep(3)

        code = f"import app\nfor i in range({TASKS}): app.add.delay(i, i)"
        processes.append(subprocess.Popen([python, "-c", code], env=env, cwd=WORK))
        recording, finished = [], 0
        deadline = time.monotonic() + 60 + TASKS / 300
        while finished < TASKS * 4 and time.monotonic() < deadline:
            message = pubsub.get_message(timeout=1)
            if message and message["type"] == "pmessage":
                recording.append((message["channel"], message["data"]))
                finished += task_events(message["data"])
        assert finished == TASKS * 4, f"recorded {finished} of {TASKS * 4} task events"
        pubsub.close()

        scrapes = {}
        for exporter, command in commands.items():
            process, http = start_exporter(command, port)
            processes.append(process)
            while True:
                try:
                    if "celery_active_worker_count{" in fetch(http):
                        break
                except OSError:
                    time.sleep(0.05)
            times = []
            for _ in range(5):
                start = time.perf_counter()
                page = fetch(http)
                times.append((time.perf_counter() - start) * 1000)
                assert f'queue_name="celery"}} {WORKERS}' in page
            scrapes[exporter] = statistics.median(times)
            process.kill()
        return recording, scrapes
    finally:
        for process in processes:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                process.kill()
            process.wait()
        stop_redis(name)


def cpu_seconds(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / TICK


def memory_mb(pid, field="VmRSS"):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith(field):
            return int(line.split()[1]) / 1024


def fetch(port):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=30) as r:
        return r.read().decode()


def measure(command, recording, expected):
    name, port, broker = start_redis()
    process = None
    try:
        start = time.perf_counter()
        process, http = start_exporter(command, port)
        while not broker.pubsub_numpat():
            assert process.poll() is None, "exporter died"
            time.sleep(0.002)
        startup = time.perf_counter() - start
        time.sleep(1)
        pid = process.pid
        idle = memory_mb(pid)

        os.kill(pid, signal.SIGSTOP)
        pipe = broker.pipeline(transaction=False)
        for i, (channel, message) in enumerate(recording):
            pipe.publish(channel, message)
            if i % 1000 == 999:
                pipe.execute()
        pipe.execute()

        before = last = cpu_seconds(pid)
        start = done = time.perf_counter()
        os.kill(pid, signal.SIGCONT)
        # Finished once it has used no CPU for a second.
        while time.perf_counter() - done < 1:
            time.sleep(0.005)
            if (used := cpu_seconds(pid)) != last:
                last, done = used, time.perf_counter()

        page = fetch(http)
        counted = sum(
            float(line.rsplit(" ", 1)[1])
            for line in page.splitlines()
            if line.startswith("celery_task_") and "_total{" in line
        )
        assert counted == expected, f"counted {counted} of {expected} events"
        return {
            "startup_ms": startup * 1000,
            "idle_mb": idle,
            "loaded_mb": memory_mb(pid),
            "events_per_second": expected / (done - start),
            "cpu_us_per_event": (last - before) / expected * 1e6,
        }
    finally:
        if process:
            process.kill()
            process.wait()
        stop_redis(name)


def main():
    WORK.mkdir(parents=True, exist_ok=True)
    python = WORK / "original" / "bin" / "python"
    if not python.exists():
        subprocess.run(["uv", "venv", "-q", "--python", "3.14", WORK / "original"], check=True)
        # kombu 5.7 imports packaging without declaring it.
        packages = [ORIGINAL, "celery[redis]==5.7.0", "packaging"]
        subprocess.run(["uv", "pip", "install", "-q", "--python", python, *packages], check=True)
    entry = WORK / "original.py"
    entry.write_text("from src.cli import cli\ncli(auto_envvar_prefix='CE')\n")

    commands = {
        "celery-stalk": [ROOT / "target/release/celery-stalk"],
        "celery-exporter": [python, entry],
    }
    recording, scrapes = record_and_scrape(python, commands)
    expected = sum(task_events(m) for _, m in recording)
    print(f"recorded {expected} task events from {WORKERS} real workers", file=sys.stderr)
    runs = {name: [] for name in commands}
    for _ in range(ROUNDS):
        for name, command in commands.items():
            runs[name].append(measure(command, recording, expected))
            print(name, {k: round(v, 1) for k, v in runs[name][-1].items()}, file=sys.stderr)
    summary = {
        name: {key: round(statistics.median(r[key] for r in rs), 2) for key in rs[0]}
        for name, rs in runs.items()
    }
    for name, ms in scrapes.items():
        summary[name]["scrape_ms"] = round(ms, 2)
    summary["task_events"] = expected
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
