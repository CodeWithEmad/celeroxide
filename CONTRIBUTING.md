# Contributing

You need Rust, Docker and [uv](https://docs.astral.sh/uv/). This is what CI runs:

```shell
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
uvx ruff check tests bench && uvx ruff format --check tests bench

cargo build --release
cd tests/e2e && uv run pytest               # Everything, about 1.5 minutes.
cd tests/e2e && uv run pytest -k rabbitmq   # A part of it.
```

## Where things are

| Path | What it does |
|---|---|
| `src/main.rs` | Starts everything and reconnects |
| `src/cli.rs` | Command line options |
| `src/server.rs` | `/metrics` and `/health` |
| `src/metrics/` | Turns events into metrics. No I/O, so test it with unit tests |
| `src/broker/` | Talks to Redis (`redis/`) and RabbitMQ (`amqp/`) |
| `tests/e2e/` | Runs the binary against real brokers and real Celery workers |
| `bench/` | The benchmark behind the numbers in the README |

## Two rules

- **Output stays compatible with celery-exporter.** `tests/e2e/test_parity.py` compares every
  sample. If a difference is on purpose, list it in the README.
- **Speed claims need `bench/run.py`.** Show the numbers before and after.

## Releasing

1. Set the version in `Cargo.toml`, run `cargo build`, and date the entry in `CHANGELOG.md`.
2. Merge that, then push a tag: `git tag v0.1.0 && git push origin v0.1.0`.
3. Approve the `pypi` job in GitHub Actions.

There is no PyPI token. PyPI trusts `release.yml` of this repository in the `pypi` environment.
