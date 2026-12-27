# GrooveMap Discogs ingestion

`discogs-ingestion` downloads, verifies, parses, and normalizes Discogs XML dumps,
then publishes versioned catalog events to RabbitMQ. Every dump file is checked against
the SHA-256 in the monthly Discogs `CHECKSUM` file; a run whose `CHECKSUM` is missing,
unreadable, or lacks a data file fails before anything is parsed or published. This repository owns the Discogs
producer, its data-quality rules, event contract, generated bindings, fixtures, state
markers, container image, tests, and release artifacts.

It is for two groups of readers:

- **Contributors** who change the producer, its rules, or the event contract.
- **Operators** who run the container and watch its health and telemetry.

```mermaid
flowchart LR
    D[Discogs XML dumps] --> V[Checksum verification]
    V --> P[Streaming XML parser]
    P --> N[Normalization and quality rules]
    N --> R[(groovemap-discogs exchanges)]
    R --> G[Discogs graph enricher]
    R --> S[Discogs SQL loader]
```

The service publishes artists, labels, masters, and releases. It runs independently
from MusicBrainz ingestion and neither coordinates nor shares a runtime lock with it.

## Quick start

Install the pinned toolchain and run the full check:

```bash
mise install
just setup
just check
```

`just setup` installs the toolchain and five pinned cargo tools through mise (`cargo-audit`,
`cargo-cyclonedx`, `cargo-deny`, `cargo-llvm-cov`, `cargo-machete`; compiling them takes
several minutes the first time), fetches the publication-hygiene base from GitHub and runs
`cargo fetch`. `just check` runs the whole gate and needs the same tools. To only build and run
the tests, `cargo test --all-features --locked` needs just a Rust toolchain and takes about two
minutes.

To see the service work end to end, run the smoke. It needs docker, and starts and removes its
own RabbitMQ at the pinned deployment image, so there is no broker or user to set up first:

```bash
just smoke
```

It creates the `groovemap` user the service logs in as, declares the four exchanges and binds a
queue to each, processes the four synthetic manifests in `contracts/extractor-smoke/v1/` as one
dump without downloading anything, then prints the events each queue received and checks them
against the fixture. It exits 0 only if every queue holds the expected events and one
`extraction_complete`.

The queues matter: the service fails closed when a message is unroutable, so a run against a
broker with no queue bound to the exchange logs `312 NO_ROUTE` and fails. That is intended. With
your own broker, create the user (RabbitMQ's built-in `guest` user only works from loopback) or
set `RABBITMQ_USERNAME` and `RABBITMQ_PASSWORD`, and bind a queue to each exchange you publish to:

```bash
rabbitmqctl add_user groovemap groovemap
rabbitmqctl set_permissions -p / groovemap ".*" ".*" ".*"
```

A local-manifest run is one-shot: it exits when its file is done and serves no `/health`. The
service itself downloads the latest complete monthly Discogs dump set, publishes events, then
checks again every `PERIODIC_CHECK_DAYS` days, and serves `/health` while it runs:

```bash
RABBITMQ_HOST=localhost DISCOGS_ROOT="$HOME/discogs-data" cargo run --locked
curl http://localhost:8000/health
```

SIGTERM or Ctrl+C starts a graceful stop: the run ends between batches (or at once while it is
listing or downloading), saves its state marker, and exits. The next start resumes the version:
files that finished are skipped, the interrupted file is read and sent again from its first
record (the marker keeps counts, not a position in the file), and an interrupted download is
fetched again from its first byte. No `file_complete` or `extraction_complete` is sent for what
was cut short. One SIGTERM is enough for a container stop. A second signal exits at once, with status 143 or 130.
The service stops with an error at startup when `HEALTH_PORT` cannot be bound.

## Configuration

The service reads environment variables. Values that do not parse fall back to the default.
Numeric values for `PERIODIC_CHECK_DAYS`, `MAX_WORKERS`, `BATCH_SIZE`, `QUEUE_SIZE`,
`PROGRESS_LOG_INTERVAL`, and `STATE_SAVE_INTERVAL` are raised to 1 if lower.

| Variable | Default | Effect |
| --- | --- | --- |
| `RABBITMQ_HOST` | `rabbitmq` | Broker host. The default is a Compose service hostname; set it for any other setup. |
| `RABBITMQ_PORT` | `5672` | Broker port. |
| `RABBITMQ_USERNAME` / `RABBITMQ_PASSWORD` | `groovemap` | Broker credentials. Set `<NAME>_FILE` to read the value from a secret file instead. |
| `DISCOGS_ROOT` | `/discogs-data` | Where dumps and [state markers](docs/state-marker-system.md) are stored. |
| `DISCOGS_EXCHANGE_PREFIX` | `groovemap-discogs` | Prefix of the RabbitMQ exchanges. |
| `PERIODIC_CHECK_DAYS` | `15` | Days between checks for a new dump. A failed check is retried sooner: after 5 minutes, then with the wait doubling up to 6 hours, until a check succeeds. |
| `HEALTH_PORT` | `8000` | Port of the HTTP endpoints below. |
| `HEALTH_BIND` | `127.0.0.1` (`0.0.0.0` in the image) | Address the control server listens on. Publish the image's port on loopback (`-p 127.0.0.1:8000:8000`) or behind a trusted proxy. |
| `TRIGGER_TOKEN` / `TRIGGER_TOKEN_FILE` | unset | Bearer token `POST /trigger` requires. Unset, `/trigger` answers 503 and starts nothing. |
| `MAX_WORKERS` | CPU count | Worker count. |
| `BATCH_SIZE` | `100` | Records per published batch. |
| `QUEUE_SIZE` | `5000` | Internal queue size. |
| `PROGRESS_LOG_INTERVAL` | `1000` | Records between progress log lines. |
| `STATE_SAVE_INTERVAL` | `5000` | Records between [state-marker checkpoints](docs/state-marker-periodic-updates.md). |
| `PUBLISH_MAX_RECORDS_PER_SEC` | `1500` | Publish pacing in records per second, across all files. Consumers write roughly 530 to 800 records a second, so publishing faster only fills RabbitMQ queues. `0` disables pacing; an empty or unparsable value falls back to `1500`. See [publish rate](docs/publish-rate.md). |
| `DISCOGS_MAX_MALFORMED_RECORDS` | `0` | Malformed records a dump file may have and still count as extracted. A file with more fails, so it is not announced complete; see [Malformed records](docs/extraction.md#malformed-records). An unparsable value falls back to `0`. |
| `DISCOGS_KEEP_VERSIONS` | `2` | Complete dump versions to keep in `DISCOGS_ROOT`. Once a version is fully downloaded, verified and extracted, older complete versions beyond this many are deleted (their four `.xml.gz` files, state marker and metadata entries; each deletion is logged with path and size). A version still being processed, or not complete, is never deleted, and neither is `.discogs_high_water.json`, which keeps a check from going back to an older dump. Must be 1 or more; `0`, a negative or unparsable value stops startup. |
| `DISCOGS_RELOAD_VERSION` | unset | Process this older Discogs version (`YYYYMMDD`) on purpose. Unset, a check never processes a version older than the newest one this data directory ever started; it fails and retries instead (see [Never an older dump](docs/extraction.md#never-an-older-dump)). Set, every check selects exactly this version from the listing, so remove it once that run is done. Add `FORCE_REPROCESS=true` if the version already completed and its marker is still present. Not a `YYYYMMDD` version stops startup. |
| `DATA_QUALITY_RULES` | unset | Path to an [extraction rules](docs/extraction-rules-guide.md) YAML file (or `--data-quality-rules`). |
| `FORCE_REPROCESS` | `false` | Reprocess every file on startup (or `-f` / `--force-reprocess`). |
| `LOCAL_MANIFEST` | unset | Run a local smoke manifest once (or `--local-manifest`). See [extraction](docs/extraction.md). |
| `FAILURE_COOLDOWN_SECS` | `600` | Seconds to sleep before exiting after a fatal failure, to avoid restart loops. `0` disables it. A one-shot `--local-manifest` run skips it, and SIGTERM or Ctrl+C ends it at once. |
| `LOG_LEVEL` | `INFO` | Case-insensitive `DEBUG`, `INFO`, `WARNING` (or `WARN`), `ERROR`, or `CRITICAL` (same as `ERROR`). Other values fall back to `INFO`; there is no `TRACE`. Applies to this crate; the AMQP client (`lapin`) logs at `warn`, or `info` under `DEBUG`. The container image sets `INFO`. |
| `ENVIRONMENT` | `development` | See [Structured logging](#structured-logging). |

Telemetry variables are listed under [Telemetry](#telemetry).

## HTTP endpoints

The service listens on `HEALTH_BIND` (default loopback; `0.0.0.0` in the image) and `HEALTH_PORT` (the image exposes `8000` and runs a `/health` check). It answers no cross-origin (CORS) requests.

`POST /trigger` can republish the whole dump (`{"force_reprocess": true}`), so it needs `Authorization: Bearer <TRIGGER_TOKEN>` (`401` without it) and answers `503` while no token is set. The read endpoints need no token. Set the token with `TRIGGER_TOKEN`, or point `TRIGGER_TOKEN_FILE` at a secret file, and publish the port on loopback:

```bash
docker run --rm -p 127.0.0.1:8000:8000 -e TRIGGER_TOKEN=change-me ...
curl -X POST -H "Authorization: Bearer $TRIGGER_TOKEN" -H 'content-type: application/json' -d '{"force_reprocess": true}' http://127.0.0.1:8000/trigger
```

| Endpoint | Purpose |
| --- | --- |
| `GET /health` | Service name, extraction status, per-entity progress and malformed records, and time since each entity last finished. Answers `200` with `"status": "healthy"`, or `503` with `"status": "unhealthy"` while `extraction_status` is `failed` (until a retry or a `/trigger` run starts). |
| `GET /metrics` | JSON progress counters, malformed-record counters, and publish error count. |
| `GET /ready` | `200` once a run has started or finished, otherwise `503`. |
| `POST /trigger` | Start a run now. Optional JSON body `{"force_reprocess": true}`. Needs the bearer token. Returns `202`, `401` (missing or wrong token), `503` (no token configured), or `409` if a run is active. |

## Development

Use `just contract` after changing `contracts/catalog-events/definitions/discogs.json`.
`just image` builds `discogs-ingestion:local`; `just release-dry-run` prepares local
release evidence without publishing, tagging, or pushing.

A tag release publishes one multi-platform image index for `linux/amd64` and `linux/arm64`.
Each platform compiles on a native runner, so the Dockerfile uses no cross toolchain or
`--target` triple. Deployments pin the index digest and each host pulls its own platform.

`just image` is not part of `just check` — the reusable CI already builds the image on
every push. Run `just image` yourself whenever you touch a compile-time `include_str!`
(e.g. a vendored vocabulary under `contracts/catalog-events/vocab`) or anything
else the Docker build context depends on, since `just check` alone won't catch a missing
`COPY`.

### Compiler cache

Rust builds go through [sccache](https://github.com/mozilla/sccache). `.mise.toml`
pins sccache and sets `RUSTC_WRAPPER=sccache` in its `[env]` table (mise must be activated),
and `just bootstrap` installs it, so every `cargo` recipe reuses previously compiled objects instead of
rebuilding them after a toolchain or dependency change.

The cache lives on local disk outside the repository: `~/Library/Caches/Mozilla.sccache`
on macOS and `~/.cache/sccache` on Linux. Set `SCCACHE_DIR` to move it. Inspect hit rates,
the resolved location, and the current size with:

```bash
sccache --show-stats
```

To compile without the cache for one command, blank the wrapper:

```bash
RUSTC_WRAPPER= just check
```

The image build carries its own cache. The builder stage installs the sha256-verified
sccache musl release and mounts a BuildKit cache at `/root/.cache/sccache`, so a repeated
`just image` reuses objects across builds and prints `sccache --show-stats` when the
application build finishes. That cache is separate from the local one above.

## Structured logging

Every log line is one JSON object in the shared GrooveMap schema the Python services emit
(`python-libraries` `common.config.setup_logging`): root `timestamp` (RFC 3339 UTC, `Z`),
`level` (lowercase; `warn` is `warning`, `trace` is `debug`), `logger` (the tracing target),
`lineno`, `event` (the message), `service` (`discogs-ingestion`) and `environment`, with the
event's own fields at the root. `environment` is read once from `ENVIRONMENT` at startup;
unset or non-Unicode values default to `development`, explicit values, including an empty
string, are preserved. Production Compose must set `ENVIRONMENT=production`. This context is
independent of `OTEL_RESOURCE_ATTRIBUTES`.

The schema keys, plus `span`, `spans` and `fields`, always win at the root: an event field
with one of those names is kept under `fields.<name>`. Span context stays nested under
`span` (innermost) and `spans` (root first). `LOG_LEVEL` filtering is unchanged.

## Telemetry

The extractor pushes OpenTelemetry metrics **and traces** over **OTLP/HTTP-protobuf** to
the collector. There is no gRPC transport and no Prometheus scrape endpoint, and the JSON
`/health`, `/metrics`, `/ready`, and `/trigger` endpoints are unchanged — they remain part
of the service's HTTP contract. Only standard OTEL environment variables are read; there
are no GrooveMap-specific telemetry variables.

| Variable | Effect |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Collector base URL, e.g. `http://otel-collector:4318`. **Unset disables metrics entirely.** |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | Per-signal override of the base URL. |
| `OTEL_METRICS_EXPORTER` | `otlp` (default) or `none` to disable export. |
| `OTEL_SERVICE_NAME` | `service.name`; the compose service key, e.g. `extractor-discogs`. Defaults to `discogs-ingestion`. |
| `OTEL_RESOURCE_ATTRIBUTES` | Extra resource attributes, e.g. `service.namespace=groovemap,deployment.environment.name=dev`. |
| `OTEL_METRIC_EXPORT_INTERVAL` | Export period in milliseconds; the SDK default is 60000. |
| `OTEL_TRACES_EXPORTER` | `otlp` (default) or `none` to disable span export. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Per-signal override of the base URL for spans. |
| `OTEL_TRACES_SAMPLER` | Sampler name; defaults to `parentbased_traceidratio`. |
| `OTEL_TRACES_SAMPLER_ARG` | Sampling ratio, 0.0–1.0. Compose sets 1.0 in dev and 0.1 in the prod overlay. |

`service.version` is always set from the crate version, and the `source` attribute on every
domain metric is the constant `discogs`.

Telemetry never fails startup: with no endpoint configured the bootstrap logs once and
installs no-op providers. Metric export runs on a periodic reader and span export on a
batch span processor, each on its own thread off the extraction path, and both are flushed
on shutdown. With traces disabled the global propagator stays a no-op, so a published
message carries no trace headers and is byte-identical to one published before tracing
existed.

Instruments emitted:

| Instrument | Kind | Attributes |
| --- | --- | --- |
| `groovemap.extraction.records` | counter | `source`, `entity` |
| `groovemap.extraction.files` | counter | `source`, `outcome` |
| `groovemap.extraction.file.progress` | gauge (0..1) | `source`, `entity` |
| `groovemap.extraction.download.bytes` | counter (`By`) | `source` |
| `groovemap.extraction.publish.confirm.duration` | histogram (`s`) | `source` |
| `groovemap.extraction.errors` | counter | `source`, `stage` |
| `messaging.client.sent.messages` | counter | `messaging.system`, `messaging.destination.name` |
| `groovemap.pipeline.reconnects` | counter | `system` |

Runtime instruments are observable: the SDK reads them on the exporter's own thread at
collection time, so nothing on the extraction path pays for them. The `process.*` family
reads `/proc/self` and needs no extra crate; off Linux those four instruments are not
registered at all, so the series is absent rather than a misleading zero. The tokio gauges
use only the stable `RuntimeMetrics` accessors — nothing behind `--cfg tokio_unstable`.

| Instrument | Kind | Attributes |
| --- | --- | --- |
| `process.cpu.time` | counter (`s`), Linux only | `cpu.mode` (`user`, `system`) |
| `process.memory.usage` | gauge (`By`, RSS), Linux only | — |
| `process.thread.count` | gauge, Linux only | — |
| `process.open_file_descriptor.count` | gauge, Linux only | — |
| `groovemap.runtime.tokio.workers` | gauge | — |
| `groovemap.runtime.tokio.alive_tasks` | gauge | — |
| `groovemap.runtime.tokio.global_queue_depth` | gauge | — |

Spans emitted, all with low-cardinality names built only from the closed sets the metric
attributes already use. No file name, id, or byte count reaches a span name or attribute,
and no span carries a payload event.

| Span | Kind | Attributes |
| --- | --- | --- |
| `extract {source} {entity}` | internal, root | `source`, `entity` |
| `download` | internal | — |
| `parse` | internal | — |
| `publish {destination}` | producer | `messaging.system`, `messaging.destination.name`, `messaging.operation.name` |

Acquisition and processing are separate phases of a run — every file is downloaded before
the first is parsed — so a file gets one `extract` root for its download and a second for
its parse and publishes, rather than one root spanning both.

Every published message carries the producer span's `traceparent` (and `tracestate` when
one is in play) in its AMQP headers, so a consumer's `process` span joins the extractor's
trace.

See the [documentation index](docs/README.md) and the [contract guide](contracts/catalog-events/README.md).
The project is licensed under the [MIT License](LICENSE).
