# celery-stalk

A fast [Prometheus](https://prometheus.io) exporter for [Celery](https://docs.celeryq.dev),
written in Rust. A drop-in replacement for
[celery-exporter](https://github.com/danihodovic/celery-exporter) on Redis.

![Time to process 400,000 events: celery-stalk 0.61s, celery-exporter 24.66s](bench/results.svg)

<p align="center"><i>Processing 400,000 events recorded from real Celery workers.</i></p>

- **41x the throughput**, for 41x less CPU per event.
- **Scrapes in 3 ms** instead of 2 seconds.
- **29 MB of memory** after 100,000 tasks, 10x less.
- **One static binary.** The container image is 1.6 MB to download, instead of 102 MB.
- **Same flags, same `CE_*` variables, same metric names.** Your dashboards and alerts
  keep working.

> **Status: v0.** Redis only. RabbitMQ and Redis Sentinel are not supported yet.

## Use it

Not on PyPI, crates.io or a container registry yet, so build it from a checkout:

```shell
cargo build --release
./target/release/celery-stalk --broker-url redis://localhost:6379/0

# or
docker build -t celery-stalk .
docker run -p 9808:9808 celery-stalk --broker-url redis://my-redis:6379/0
```

Metrics are on `:9808/metrics`, health on `:9808/health`.

Celery has to send events. Start the workers with `-E`, or configure:

```python
app.conf.worker_send_task_events = True
app.conf.task_send_sent_event = True  # For task_sent and queue wait time.
```

`celery-stalk --help` lists every option.

## Benchmarks

| | celery-stalk | celery-exporter | |
|---|---:|---:|---:|
| Events per second | 658,632 | 16,220 | 41x |
| CPU per event | 1.5 µs | 61.3 µs | 41x |
| Scrape, 2 live workers | 2.7 ms | 2,020.5 ms | 754x |
| Memory, idle | 4 MB | 51 MB | 13x |
| Memory, right after the replay | 29 MB | 299 MB | 10x |
| Startup until listening | 3 ms | 175 ms | 56x |
| Image download, amd64 | 1.6 MB | 102 MB | 63x |

The input is real: Celery 5.7 workers ran 100,000 tasks, and every event they
published was recorded. The same recording is then replayed to each exporter through a
fresh Redis, and a run only counts if the exporter reports every event. Numbers are the
median of 3 runs, one exporter at a time, on an Intel Core Ultra 7 258V. Scrapes were
timed while the workers were running. The published numbers use
`TASKS=100000`. The default of 20,000 takes about a minute:

```shell
cargo build --release && uv run bench/run.py
```

What this does not say: at a few hundred events per second both exporters keep up fine.
There, the gains are memory and scrape time. The tasks are small, so events with large
arguments will cost both exporters more.

### Why the scrape is so much faster

To learn which queues the workers consume, an exporter broadcasts a question and waits for
answers. The original waits a fixed second, twice, because it can't know how many answers
to expect. Redis tells the publisher how many workers received the question, so
celery-stalk stops waiting once they have all answered. If a worker is stuck, it gives up
after a second too.

## Tested against the original

The [parity test](tests/e2e/test_parity.py) runs both exporters on the same Redis with real
Celery workers, sends tasks that succeed, fail, retry, get rejected, get revoked and wait
for a countdown, then compares **every sample of every metric**. It covers Celery 5.3, 5.5
and 5.7, the prefork, threads and solo pools, and the flags that change the output.

The [other end-to-end tests](tests/e2e/test_behaviour.py) kill workers, freeze and restart
Redis, use TLS with client certificates, and send garbage.

```shell
cargo test
cargo build --release && cd tests/e2e && uv run pytest  # Needs Docker and uv.
```

## Differences from celery-exporter

- `queue_length` counts messages of every priority. The original only counts the default
  one.
- It remembers the last 100,000 tasks instead of 10,000 (`--max-tasks`), so a long backlog
  doesn't lose queue names and wait times.
- Queue wait time is right when clients and workers are in different time zones. With a
  client on UTC and a worker in Tokyo, the original reports 9 hours for an instant task.
- With the generic hostname flags, series with the same task and queue expire together
  instead of one by one.
- No `active_consumer_count`, which only exists for RabbitMQ, and no `_created` series.
- Only the Prometheus text format, and only JSON events, which is Celery's default.
- One extra metric: `exporter_tracked_tasks`.

## License

MIT. The metric names, help texts and command line come from
[celery-exporter](https://github.com/danihodovic/celery-exporter) by Dani Hodovic and
contributors, also MIT. This project is not affiliated with it.
