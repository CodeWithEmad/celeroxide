"""Run the original exporter next to ours on one broker, and compare every sample."""

import json
import random
import time
from collections import Counter

import pytest
import redis

from conftest import RABBITMQ_IMAGE, eventually

FINISHED = 30 + 10 + 3 + 1 + 1  # add, mail, flaky, countdown, reports


def comparable(samples):
    return {
        key: value
        for key, value in samples.items()
        # Creation timestamps, and the one metric that only we have.
        if not key[0].endswith("_created") and "exporter_tracked_tasks" not in key[0]
    }


def whatever_the_order(samples):
    """RabbitMQ keeps the order of events per connection only. The two exporters can see a
    worker's task-received and the client's task-sent in a different order, which decides the
    hostname of a task and whether its wait is known. `test_same_metrics_in_any_order`
    compares those, with the order under control."""
    result = Counter()
    for (name, labels), value in samples.items():
        if "queue_wait_time" not in name:
            if "_task_" in name:
                labels = tuple(label for label in labels if label[0] != "hostname")
            result[name, labels] += value
    return dict(result)


def difference(ours, theirs):
    return {
        key: (ours.get(key), theirs.get(key))
        for key in ours.keys() | theirs.keys()
        if ours.get(key) != pytest.approx(theirs.get(key), rel=1e-12, abs=1e-9)
    }


@pytest.mark.parametrize(
    "celery, pool, flags",
    [
        ("celery[redis]==5.7.0", "prefork", []),
        # Before 5.7 the threads pool itself loses events under load, for any exporter.
        ("celery[redis]==5.7.0", "threads", []),
        ("celery[redis]==5.5.3", "prefork", []),
        ("celery[redis]==5.3.6,kombu==5.3.7", "solo", []),
        (
            "celery[redis]==5.7.0",
            "prefork",
            ["--generic-hostname-task-sent-metric", "--generic-hostname-worker-task-metric"]
            + ["--static-label", "env=prod", "--metric-prefix", "jobs_", "-Q", "idle"]
            + ["--buckets", "0.01,1,5", "--queue-wait-buckets", "0.5,2,60"]
            + ["--default-queue-name", "main"],
        ),
    ],
    ids=["5.7-prefork", "5.7-threads", "5.5-prefork", "5.3-solo", "every-flag"],
)
def test_same_metrics_on_redis(broker, celeroxide, original, worker, client, celery, pool, flags):
    _, port = broker()
    compare(
        f"redis://127.0.0.1:{port}/1", celeroxide, original, worker, client, celery, pool, flags
    )


@pytest.mark.parametrize("celery", ["celery==5.7.0", "celery==5.3.6,kombu==5.3.7"])
def test_same_metrics_on_rabbitmq(rabbitmq, celeroxide, original, worker, client, celery):
    if "5.3" in celery and RABBITMQ_IMAGE.startswith("rabbitmq:4"):
        pytest.skip("RabbitMQ 4 refuses the queues that Celery 5.3 declares")
    # One queue that doesn't exist, which RabbitMQ answers with an error.
    a = compare(
        rabbitmq,
        celeroxide,
        original,
        worker,
        client,
        celery,
        "prefork",
        ["-Q", "nope"],
        ordered=False,
    )
    assert a["celery_active_consumer_count", (("queue_name", "celery"),)] == 2
    assert a["celery_active_consumer_count", (("queue_name", "nope"),)] == 0


def test_same_metrics_on_sentinel(sentinel, celeroxide, original, worker, client):
    url = sentinel[0].split(";")[-1]
    options = {"master_name": "jobs"}
    flags = ["--broker-transport-option", "master_name=jobs"]
    compare(url, celeroxide, original, worker, client, "celery[redis]", "prefork", flags, options)


def test_same_metrics_in_any_order(broker, celeroxide, original):
    _, port = broker()
    url = f"redis://127.0.0.1:{port}/0"
    ours, theirs = celeroxide(url), original(url)
    # The original says it is healthy before it listens.
    connection = redis.Redis(port=port)
    eventually(lambda: len(connection.client_list(_type="pubsub")) == 2)
    seed = random.randrange(10**6)
    print("seed", seed)  # Shown when the test fails.
    rng = random.Random(seed)
    now = time.time()
    attempt = [
        {"type": "task-sent", "hostname": "gen1@web", "queue": "mail"},
        {"type": "task-received", "hostname": "w@box1"},
        {"type": "task-started", "hostname": "w@box1"},
    ]
    endings = [
        {"type": "task-succeeded", "hostname": "w@box2", "runtime": 0.2},
        {"type": "task-failed", "hostname": "w@box2", "exception": "KeyError('a')"},
        {"type": "task-rejected", "hostname": "w@box2"},
        {"type": "task-revoked", "hostname": "w@box2"},
    ]
    for i in range(300):
        retried = {"type": "task-retried", "hostname": "w@box1", "exception": "OSError()"}
        events = [*attempt, retried, *attempt, rng.choice(endings)]
        # Around 0.05 s apart, to land on both sides of that bucket's edge.
        events = [
            {**event, "timestamp": now + n * 0.025 + rng.uniform(-1e-6, 1e-6)}
            for n, event in enumerate(events)
        ]
        rng.shuffle(events)
        for event in events:
            event["uuid"] = f"task-{i}"
            if event["type"] in ("task-sent", "task-received"):
                event["name"] = f"job{i}"  # A name per task, so that no two errors cancel out.
            message = {
                "body": json.dumps(event),
                "content-type": "application/json",
                "properties": {"delivery_tag": "x", "delivery_info": {"exchange": "celeryev"}},
            }
            channel = f"/0.celeryev/{event['type'].replace('-', '.')}"
            assert connection.publish(channel, json.dumps(message)) == 2
    eventually(lambda: ours.value("celery_exporter_tracked_tasks") == 300)
    eventually(lambda: not difference(comparable(ours.samples()), comparable(theirs.samples())), 30)
    assert len(ours.samples()) > 3000


def compare(
    url, celeroxide, original, worker, client, celery, pool, flags, options=None, ordered=True
):
    theirs = original(url, *flags)
    ours = celeroxide(url, *flags)
    worker(url, "w1@box1", "-P", pool, celery=celery, options=options)
    worker(url, "w2@box2", "-P", pool, "-Q", "celery", celery=celery, options=options)
    client(url, celery=celery, options=options)

    prefix = "jobs_" if "jobs_" in flags else "celery_"
    deadline = time.monotonic() + 40
    while True:
        a, b = comparable(ours.samples()), comparable(theirs.samples())
        done = sum(v for (n, _), v in a.items() if n == f"{prefix}task_succeeded_total")
        diff = (
            difference(a, b)
            if ordered
            else difference(whatever_the_order(a), whatever_the_order(b))
        )
        if (done >= FINISHED and not diff) or time.monotonic() > deadline:
            break
        time.sleep(0.5)
    assert not diff
    assert done == FINISHED, a

    # Guard against two equally empty pages.
    def total(name):
        return sum(v for (n, _), v in a.items() if n == f"{prefix}{name}")

    assert total("task_failed_total") >= 3  # Newer Celery also counts rejects.
    assert total("task_retried_total") == 6
    assert total("task_rejected_total") == 3
    assert total("task_revoked_total") == 1
    assert total("worker_up") == 2
    assert total("task_runtime_count") == FINISHED
    # Not every one: a task can start before the client gets to send its task-sent.
    assert total("task_queue_wait_time_count") > FINISHED / 2
    assert total("active_worker_count") == 4
    return a
