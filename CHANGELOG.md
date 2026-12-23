# Changelog

## 0.1.1 (2026-12-23)

- Update lapin, the RabbitMQ client, to 4.13. It fixes hangs when a connection or login fails,
  and a panic in its network buffer.

## 0.1.0 (2026-12-23)

First version.

- Drop-in replacement for celery-exporter 0.12: same options, environment variables and metrics.
- Redis, Redis Sentinel and RabbitMQ, with TLS and client certificates.
