# devin-daemon

A Python service and embeddable, bounded ingestion queue for forwarding Devin
session events as OTLP traces, metrics and logs. It does not poll the Devin API:
integrate the queue with a worker, or replace the ingestion adapter to connect
an external producer. The standalone command runs the service and health
endpoints but does not generate sample data.

## Install and run

Requires Python 3.10 or later.

```sh
python -m pip install .
devin-daemon
curl http://127.0.0.1:8080/healthz
```

Set environment variables through your service manager or secret store, not
command-line arguments. The default collector is `http://localhost:4317`
(gRPC). OTLP/HTTP defaults to `http://localhost:4318` and appends the standard
`/v1/traces`, `/v1/metrics`, and `/v1/logs` paths.

| Variable | Default | Description |
| --- | --- | --- |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` | `grpc` or `http/protobuf` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | protocol-dependent | Collector base URL, `http` or `https`; no credentials, query, or fragment |
| `OTEL_EXPORTER_OTLP_HEADERS` | empty | Comma-separated `key=value` headers; percent-encode special characters per OTLP |
| `OTEL_EXPORTER_OTLP_CERTIFICATE` | system CA | CA certificate file for TLS |
| `OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE` | empty | Client certificate file for mTLS |
| `OTEL_EXPORTER_OTLP_CLIENT_KEY` | empty | Client key file for mTLS; required with client certificate |
| `ENV` | `development` | `deployment.environment` resource attribute |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL` |
| `DEVIN_QUEUE_SIZE` | `1024` | Maximum pending ingestion events |
| `DEVIN_BATCH_QUEUE_SIZE` | `2048` | Maximum pending spans or logs per SDK processor |
| `DEVIN_BATCH_SIZE` | `512` | Maximum spans or logs per export batch |
| `DEVIN_EXPORT_INTERVAL_MS` | `5000` | Span/log batch delay and metric export interval |
| `DEVIN_EXPORT_TIMEOUT_MS` | `10000` | Export and flush timeout per provider, in milliseconds |
| `DEVIN_HEALTH_HOST` | `127.0.0.1` | Health server bind address |
| `DEVIN_HEALTH_PORT` | `8080` | Health server port |

Use an `https` endpoint and the certificate variables for TLS/mTLS; use the
headers variable to supply authentication credentials. Configure permissions
on secret and certificate files appropriately. The official exporters perform
bounded retries with backoff for transient errors, including HTTP 429/503 and
gRPC unavailable/resource-exhausted errors. Exports are best-effort, not a
durable queue.

For systemd, install in a virtual environment and use for example:

```ini
[Service]
ExecStart=/opt/devin-daemon/bin/devin-daemon
EnvironmentFile=/etc/devin-daemon/environment
Restart=on-failure
TimeoutStopSec=90
```

Protect the environment file, and increase `TimeoutStopSec` as needed for the
configured timeouts and collector. In containers, run `devin-daemon` as the
foreground process (or use an init that forwards signals). Bind the health
server to `0.0.0.0` only when the container/network policy requires it.

## Ingestion

The queue is thread-safe **within the hosting process**; it is not a network or
inter-process listener. `submit` returns `False` when stopped, full, invalid,
or larger than 16 KiB. It snapshots and redacts accepted events before queuing.
The worker records a span, a `devin.session.events` counter, an optional
`devin.session.duration` histogram in seconds, and a log per event.

```python
from devin_daemon.config import Config
from devin_daemon.daemon import Daemon, sample_emit

daemon = Daemon(Config.from_env())
daemon.start()
try:
    sample_emit(daemon)
    daemon.submit("devin.session.completed", {"session.id": "example"},
                  "Session completed", duration_seconds=12.5)
finally:
    daemon.shutdown()
```

The ingestion hook redacts sensitive keys recursively and common inline
`key=value` / `key: value` patterns in strings. It is not a general
data-loss-prevention system: avoid placing secrets in free-form text or values
under unrelated keys. Send all event data through `submit`; direct SDK use
bypasses this hook.

## Health and shutdown

`/healthz` reports process liveness; `/readyz` returns 200 while the ingestion
worker accepts events, otherwise 503. Both return JSON with `queued_events`,
`dropped_events` (rejected or processing-failed ingestion events),
`exported_batches`, and `failed_batches` (exporter results). Batch counters
cover all three signals and include metric exports. SDK-internal queue
evictions are not exposed by the SDK and are **not** included in dropped
events. A successful flush only means pending SDK work was processed, not that
the collector accepted every batch; monitor failed batches as well.

SIGTERM and SIGINT stop ingestion, drain accepted events, flush the providers,
and shut down the exporters. The default health address is loopback-only.

## Tests

```sh
python -m unittest discover -s tests -v
```
