"""Run the original exporter next to ours on one broker, and compare every sample."""

import time

import pytest

from conftest import RABBITMQ_IMAGE

FINISHED = 30 + 10 + 3 + 1 + 1  # add, mail, flaky, countdown, reports


def comparable(samples):
    return {
        key: value
        for key, value in samples.items()
        # Creation timestamps, and the one metric that only we have.
        if not key[0].endswith("_created") and "exporter_tracked_tasks" not in key[0]
    }


def difference(ours, theirs):
    return {
        key: (ours.get(key), theirs.get(key))
        for key in ours.keys() | theirs.keys()
        if ours.get(key) != pytest.approx(theirs.get(key), abs=1e-3)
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
def test_same_metrics_on_redis(broker, stalk, original, worker, client, celery, pool, flags):
    _, port = broker()
    compare(f"redis://127.0.0.1:{port}/1", stalk, original, worker, client, celery, pool, flags)


@pytest.mark.parametrize("celery", ["celery==5.7.0", "celery==5.3.6,kombu==5.3.7"])
def test_same_metrics_on_rabbitmq(rabbitmq, stalk, original, worker, client, celery):
    if "5.3" in celery and RABBITMQ_IMAGE.startswith("rabbitmq:4"):
        pytest.skip("RabbitMQ 4 refuses the queues that Celery 5.3 declares")
    # One queue that doesn't exist, which RabbitMQ answers with an error.
    a = compare(rabbitmq, stalk, original, worker, client, celery, "prefork", ["-Q", "nope"])
    assert a["celery_active_consumer_count", (("queue_name", "celery"),)] == 2
    assert a["celery_active_consumer_count", (("queue_name", "nope"),)] == 0


def test_same_metrics_on_sentinel(sentinel, stalk, original, worker, client):
    url = sentinel[0].split(";")[-1]
    options = {"master_name": "jobs"}
    flags = ["--broker-transport-option", "master_name=jobs"]
    compare(url, stalk, original, worker, client, "celery[redis]", "prefork", flags, options)


def compare(url, stalk, original, worker, client, celery, pool, flags, options=None):
    theirs = original(url, *flags)
    ours = stalk(url, *flags)
    worker(url, "w1@box1", "-P", pool, celery=celery, options=options)
    worker(url, "w2@box2", "-P", pool, "-Q", "celery", celery=celery, options=options)
    client(url, celery=celery, options=options)

    prefix = "jobs_" if "jobs_" in flags else "celery_"
    deadline = time.monotonic() + 40
    while True:
        a, b = comparable(ours.samples()), comparable(theirs.samples())
        done = sum(v for (n, _), v in a.items() if n == f"{prefix}task_succeeded_total")
        diff = difference(a, b)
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
    assert total("task_queue_wait_time_count") > FINISHED
    assert total("active_worker_count") == 4
    return a
