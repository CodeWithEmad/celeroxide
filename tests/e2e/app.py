"""The Celery app that the real workers in these tests run."""

import json
import os
import time

from celery import Celery
from celery.exceptions import Reject
from kombu import Exchange, Queue

app = Celery("app", broker=os.environ["BROKER_URL"])
app.conf.update(
    worker_send_task_events=True,
    task_send_sent_event=True,
    task_ignore_result=True,
    broker_connection_retry_on_startup=True,
    broker_transport_options=json.loads(os.environ.get("TRANSPORT_OPTIONS", "{}")),
    broker_use_ssl=json.loads(os.environ.get("SSL_OPTIONS", "null")),
    task_queues=[Queue(q, Exchange(q), routing_key=q) for q in ("celery", "emails", "reports")],
    task_routes={"mail": {"queue": "emails"}},
)


@app.task(name="add")
def add(x, y):
    return x + y


@app.task(name="mail")
def mail():
    time.sleep(0.02)


@app.task(name="fail")
def fail(kind):
    raise {"value": ValueError, "key": KeyError}[kind]('bad "input" (x)')


@app.task(name="flaky", bind=True, max_retries=2)
def flaky(self):
    if self.request.retries < 2:
        raise self.retry(countdown=0.3, exc=RuntimeError("again"))


@app.task(name="reject", acks_late=True)
def reject():
    raise Reject("no", requeue=False)


@app.task(name="sleep")
def sleep(seconds):
    time.sleep(seconds)


def workload():
    """Every task outcome Celery has an event for."""
    for i in range(30):
        add.delay(i, i)
    for _ in range(10):
        mail.delay()
    for kind in ("value", "value", "key"):
        fail.delay(kind)
    for _ in range(3):
        flaky.delay()
        reject.delay()
    add.apply_async((1, 1), countdown=1)
    add.apply_async((1, 1), queue="reports")
    app.control.revoke("revoke-me")
    time.sleep(0.5)
    add.apply_async((1, 1), task_id="revoke-me")


if __name__ == "__main__":
    workload()
