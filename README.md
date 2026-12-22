# celeroxide

![celeroxide: fast Prometheus metrics for Celery. A crab runs with a torch and a celery stalk](https://raw.githubusercontent.com/CodeWithEmad/celeroxide/main/.github/banner.jpg)

A fast [Prometheus](https://prometheus.io) exporter for [Celery](https://docs.celeryq.dev),
written in Rust. A drop-in replacement for
[celery-exporter](https://github.com/danihodovic/celery-exporter), for Redis, Redis Sentinel
and RabbitMQ.

![Time to process 400,000 events: celeroxide 0.89s, celery-exporter 32.51s](https://raw.githubusercontent.com/CodeWithEmad/celeroxide/main/bench/results.svg)

<p align="center"><i>Processing 400,000 events recorded from real Celery workers.</i></p>

- **37x the throughput**, for 37x less CPU per event.
- **Scrapes in 8 ms** instead of 2 seconds.
- **30 MB of memory** after 100,000 tasks, 10x less.
- **One static binary.** The container image is 2.4 MB to download, instead of 102 MB.
- **Same flags, same `CE_*` variables, same metric names.** Your dashboards and alerts
  keep working.

> **Status: v0.** Tested against real brokers and workers, but new. Run it next to your current
> exporter for a while before you switch.

## Use it

```shell
uvx celeroxide --broker-url redis://localhost:6379/0

# or
docker run -p 9808:9808 ghcr.io/codewithemad/celeroxide --broker-url redis://my-redis:6379/0
```

`pip install celeroxide` works too. The [releases](https://github.com/CodeWithEmad/celeroxide/releases)
have plain binaries for Linux and macOS. To build it yourself, run `cargo build --release`.

Metrics are on `:9808/metrics`, health on `:9808/health`.

Celery has to send events. Start the workers with `-E`, or configure:

```python
app.conf.worker_send_task_events = True
app.conf.task_send_sent_event = True  # For task_sent and queue wait time.
```

`celeroxide --help` lists every option.

| Broker | `--broker-url` |
|---|---|
| Redis | `redis://:password@host:6379/0`, or `rediss://` for TLS |
| Redis Sentinel | `sentinel://host1:26379/0;sentinel://host2:26379/0`, with `--broker-transport-option master_name=mymaster` |
| RabbitMQ | `amqp://user:password@host:5672/vhost`, or `amqps://` for TLS |

Certificates go in `--broker-ssl-option`, for example `ca_certs=/certs/ca.pem`. By default the
exporter exits when it loses the broker, like the original. `--retry-interval 5` makes it
reconnect instead.

### Moving from celery-exporter

Swap the image and keep the rest. On Kubernetes, the original's Helm chart works as is:

```yaml
image:
  repository: ghcr.io/codewithemad/celeroxide
  tag: 0.1.0
env:
  - name: CE_BROKER_URL
    value: redis://redis:6379/0
```

It runs with a read-only root filesystem, as a non-root user and without capabilities.

## Benchmarks

| | celeroxide | celery-exporter | |
|---|---:|---:|---:|
| Events per second | 450,566 | 12,304 | 37x |
| CPU per event | 2.2 µs | 80.8 µs | 37x |
| Scrape, 2 live workers | 7.7 ms | 2,027 ms | 262x |
| Memory, idle | 5 MB | 51 MB | 10x |
| Memory, right after the replay | 30 MB | 299 MB | 10x |
| Startup until listening | 4 ms | 210 ms | 59x |
| Image download, amd64 | 2.4 MB | 102 MB | 42x |

The input is real: Celery 5.7 workers ran 100,000 tasks, and every event they
published was recorded. The same recording is then replayed to each exporter through a
fresh Redis, and a run only counts if the exporter reports every event. Numbers are the
median of 3 runs, one exporter at a time, on an Intel Core Ultra 7 258V laptop that
was busy with other work too. On a quieter one, both are faster and the ratio was 41x. With the default
20,000 tasks it is about 31x. Scrapes were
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
celeroxide stops waiting once they have all answered. If a worker is stuck, it gives up
after a second too.

RabbitMQ doesn't tell. There, celeroxide waits for every worker that recently sent a
heartbeat or answered the previous scrape. Only the first scrape, and the one after a worker
disappears, take a second. The benchmark above is on Redis.

## Tested against the original

The [parity test](https://github.com/CodeWithEmad/celeroxide/blob/main/tests/e2e/test_parity.py) runs both exporters on the same broker with
real Celery workers, sends tasks that succeed, fail, retry, get rejected, get revoked and wait
for a countdown, then compares **every sample of every metric**. It covers Redis,
Sentinel and RabbitMQ, Celery 5.3, 5.5 and 5.7, the prefork, threads and solo pools, and the
flags that change the output. On RabbitMQ it leaves out wait times and which host ran a task, as
the two exporters can receive events in a different order there. A separate test covers those by
sending both the same events, shuffled.

The other end-to-end tests, for [Redis](https://github.com/CodeWithEmad/celeroxide/blob/main/tests/e2e/test_behaviour.py) and
[RabbitMQ](https://github.com/CodeWithEmad/celeroxide/blob/main/tests/e2e/test_rabbitmq.py), kill workers, freeze and restart the broker, fail over
to another Redis master, use TLS with client certificates, and send garbage. CI runs all of it
on Redis 6, 7 and 8 and RabbitMQ 3 and 4.

[CONTRIBUTING.md](https://github.com/CodeWithEmad/celeroxide/blob/main/CONTRIBUTING.md) shows how to run them.

## Differences from celery-exporter

- `queue_length` counts messages of every priority. The original only counts the default
  one.
- It remembers the last 100,000 tasks instead of 10,000 (`--max-tasks`), so a long backlog
  doesn't lose queue names and wait times.
- Queue wait time is right when clients and workers are in different time zones. With a
  client on UTC and a worker in Tokyo, the original reports 9 hours for an instant task.
- With the generic hostname flags, series with the same task and queue expire together
  instead of one by one.
- No `_created` series.
- `amqps://` always verifies certificates. To trust your own CA, set `ca_certs`.
- Only the Prometheus text format, and only JSON events, which is Celery's default.
- One extra metric: `exporter_tracked_tasks`.

## License

MIT. celeroxide is written from scratch. It keeps the metric names and options of
[celery-exporter](https://github.com/danihodovic/celery-exporter) by Dani Hodovic and
contributors, so that you can switch without changing anything else. The two projects are not
affiliated.
