# Live ride-hailing stream

Ride-hailing pipelines emit duplicate, out-of-order, and malformed order lifecycle events (`CREATED`, `ASSIGNED`, `PICKED_UP`, `COMPLETED`, and `CANCELLED`). Naive consumers lose records on crash when auto-commit is enabled, overwrite terminal order states with late arrivals, or slow down operational databases with analytics queries.

This portfolio project builds a real-time event streaming pipeline that runs locally on Windows with two Docker containers (`apache/kafka:4.4.0` and `postgres:18`), Python 3.13 via `uv`, and Apache Parquet archival. It excludes Databricks, Airflow, and MinIO so every reliability and storage trade-off stays visible in plain Python and SQL.

| Area | Status | Evidence |
| :--- | :--- | :--- |
| Docker KRaft broker and PostgreSQL 18 stack | Implemented | `compose.yaml` with healthchecks, named volumes, and `127.0.0.1` bindings |
| Fail-fast typed config and secret redaction | Implemented | `src/live_ride_hailing_stream/config.py` and `tests/unit/test_config.py` |
| Producer, DLQ handler, and writer consumer | Planned (Phase 1) | Registered scripts in `pyproject.toml` |
| PostgreSQL durability and indexing benchmark | Planned (Phase 2) | `sql/` migrations and `EXPLAIN ANALYZE` runs |
| Event-time 1-minute tumbling windows | Planned (Phase 3) | `domain/windowing.py` and `analytics-group` |
| Parquet archival and observability CLI | Planned (Phase 4) | `storage/parquet_writer.py` and `observability/metrics.py` |

## Architecture

One producer sends ride events to the Kafka topic `ride-events` (3 partitions, replication factor 1) and routes malformed payloads to `ride-events-dlq` (1 partition, replication factor 1). Two independent consumer groups read from `ride-events` without sharing storage or offsets.

![Live ride-hailing stream architecture](docs/assets/architecture.svg)

| Component | Identifier | Responsibility | Delivery and offset rule |
| :--- | :--- | :--- | :--- |
| Producer | `ride-producer` | Sends simulated ride events with `order_id` as the partition key. Supports `normal`, `duplicate`, `out-of-order`, and `poison-pill` modes. | Enables `enable.idempotence` and calls `flush()` before exit. |
| Kafka broker | `ride-events` and `ride-events-dlq` | Stores append-only logs and assigns sequential offsets per partition. | Keeps separate `__consumer_offsets` per consumer group. |
| Writer group | `writer-group` (1 to 3 consumers) | Validates events, routes poison pills to `ride-events-dlq`, inserts history into `order_events`, and updates `orders_current_state`. | Sets `enable.auto.commit` to `False` and calls `commit(asynchronous=False)` after each PostgreSQL transaction succeeds. |
| Analytics group | `analytics-group` (1 consumer) | Reads partitions 0, 1, and 2 directly from Kafka, aggregates 1-minute tumbling windows, and writes batches to Parquet. | Does not query PostgreSQL and commits offsets manually after each safe flush. |
| Observability CLI | `ride-metrics` | Reports pipeline freshness, event volume per minute, and consumer lag per group. | Reads metadata and committed offsets without altering consumer state. |

## Engineering decisions

- **At-least-once delivery with manual commits.** Both consumer groups set `enable.auto.commit` to `False` and run `commit(asynchronous=False)` only after a PostgreSQL commit or Parquet flush completes. Workers call `consumer.close()` on `SIGINT` and `SIGTERM` so offsets and group membership close cleanly.
- **Dead-letter isolation for poison pills.** Invalid JSON and Pydantic validation failures go to `ride-events-dlq` with the error reason. One bad message does not trap a partition in an infinite retry loop.
- **Pure domain layer with zero external dependencies.** `events.py`, `state_machine.py`, and `windowing.py` never import `confluent_kafka`, `psycopg`, or `pyarrow`. Unit tests in `tests/unit/` run fast without Docker, while `tests/integration/` tests live broker and database constraints.
- **Append-only history paired with guarded state updates.** `order_events` accepts every valid event, including late arrivals, and deduplicates retries through `UNIQUE (event_id)` with `ON CONFLICT DO NOTHING`. `orders_current_state` locks terminal states (`COMPLETED` and `CANCELLED`) and rejects older `event_time` updates. Conflicting terminal statuses go to `order_status_conflicts` instead of overwriting state.
- **Independent analytics consumer group.** `analytics-group` reads all three partitions straight from Kafka with its own `__consumer_offsets` instead of polling PostgreSQL. Operational writes and analytical aggregations scale and fail separately.
- **Fail-fast and secret-safe configuration.** `Settings` in `src/live_ride_hailing_stream/config.py` uses `frozen=True`, wraps `POSTGRES_PASSWORD` in `SecretStr`, sets `hide_input_in_errors=True`, ignores extra Docker Compose keys with `extra="ignore"`, and normalizes blank or `None` `LOG_LEVEL` values to `INFO`.
- **Explicit local container hygiene.** `compose.yaml` runs combined KRaft `apache/kafka:4.4.0` with `KAFKA_AUTO_CREATE_TOPICS_ENABLE` set to `false`, a 512 MB JVM heap cap, and a broker healthcheck. `postgres:18` mounts its named volume at `/var/lib/postgresql` and binds ports to `127.0.0.1`. `sql/002_indexes.sql` stays outside container `initdb` so before and after `EXPLAIN ANALYZE` measurements stay valid.

## Verification and chaos drills

Each phase ends with a targeted verification or controlled failure drill.

| Scenario | What it proves | Status |
| :--- | :--- | :--- |
| Typed config, secret redaction, port bounds, and `LOG_LEVEL` normalization (`tests/unit/test_config.py`) | Invalid env values fail at startup and raw passwords stay masked in logs and errors. | Verified |
| Four consumers in `writer-group` with consumer 2 stopped | Kafka rebalances partitions to remaining consumers without manual intervention. | Planned (Phase 1) |
| Malformed payload injection | Poison pills route to `ride-events-dlq` without blocking valid events. | Planned (Phase 1) |
| Duplicate events and late `CREATED` after `COMPLETED` | `UNIQUE (event_id)` blocks duplicates and guarded updates protect terminal states. | Planned (Phase 2) |
| Tens of thousands of seeded rows before and after `sql/002_indexes.sql` | `EXPLAIN ANALYZE` shifts from sequential scan to index scan. | Planned (Phase 2) |
| Late events within 20-second tolerance | Event-time 1-minute tumbling windows stay accurate compared to processing time. | Planned (Phase 3) |
| Row storage versus columnar storage (`scripts/compare_row_vs_columnar.py`) | Measures file size and single-column aggregation speed for PostgreSQL versus Parquet. | Planned (Phase 4) |

## Event schema and PostgreSQL tables

Each message on `ride-events` carries these fields:

- `event_id` is a unique UUID or string used for idempotent deduplication in `order_events`.
- `order_id` is the ride identifier, Kafka partition key, and primary key of `orders_current_state` (for example, `ORD-101`).
- `status` is an enum with values `CREATED`, `ASSIGNED`, `PICKED_UP`, `COMPLETED`, and `CANCELLED`.
- `event_time` is the UTC timestamp when the event happened at the sender.
- `driver_id`, `pickup_zone`, and `fare_idr` store the trip attributes.
- `sequence_number` is an optional increasing integer that breaks ties when two events share the same `event_time`.

Phase 2 creates three PostgreSQL tables:

- `order_events` stores append-only event history, including late events, with `UNIQUE (event_id)` and `ON CONFLICT DO NOTHING`.
- `orders_current_state` keeps the latest state per order. It rejects updates when the stored status is already `COMPLETED` or `CANCELLED`. It accepts an update only when the new `event_time` is newer, or when the `event_time` matches and the status rank or `sequence_number` is higher.
- `order_status_conflicts` records conflicting terminal statuses without overwriting the stored state.

## Tech stack

The project uses these versions from `pyproject.toml`, `compose.yaml`, and `.python-version`:

| Component | Version or tool | Notes |
| :--- | :--- | :--- |
| Message broker | `apache/kafka:4.4.0` | Combined KRaft mode with `KAFKA_AUTO_CREATE_TOPICS_ENABLE` set to `false`, heap capped at 512 MB (`-Xmx512m -Xms512m`), and a healthcheck via `kafka-broker-api-versions.sh`. |
| Relational database | `postgres:18` | Named volume mounted at `/var/lib/postgresql` with a `pg_isready` healthcheck. |
| Python runtime | Python `3.13` via `uv` | Uses `src` layout with `uv_build`. |
| Kafka client | `confluent-kafka>=2.16.2` | Python binding to `librdkafka` for producers and consumers. |
| PostgreSQL driver | `psycopg[binary]>=3.3.10` | Binary wheel driver for PostgreSQL connections and transactions. |
| Validation and config | `pydantic>=2.14.4` and `pydantic-settings>=2.16.4` | Typed event contracts and fail-fast `.env` parsing. |
| Parquet storage | `pyarrow>=27.0.0` and `tzdata>=2026.6` | Columnar archival. `tzdata` supplies UTC timezone data on Windows. |
| Linting and tests | `ruff>=0.17.8` and `pytest>=9.2.0` | Runs `pytest` with `strict = true` and `--import-mode=importlib`. |
| SQL inspection | DBeaver | Connects to PostgreSQL locally to inspect tables and `EXPLAIN ANALYZE` plans. |

## Quickstart

Run these commands from the repository root in PowerShell:

1. Install dependencies with `uv sync`.
2. Create `.env` with the required Kafka and PostgreSQL variables from the Configuration table.
3. Start Kafka and PostgreSQL with `docker compose up -d`.
4. Confirm both containers report healthy status with `docker compose ps`.
5. Run the configuration unit tests and linter:

```powershell
uv run pytest tests/unit/test_config.py
uv run ruff check src/live_ride_hailing_stream/config.py tests/unit/test_config.py
```

The four CLI scripts declared in `pyproject.toml` (`ride-producer`, `ride-writer`, `ride-analytics`, and `ride-metrics`) become runnable as their modules land in Phases 1 through 4.

## Configuration

`Settings` in `src/live_ride_hailing_stream/config.py` reads environment variables and `.env`, strips surrounding whitespace, ignores unknown keys such as Docker Compose variables, and prevents mutation with `frozen=True`. `POSTGRES_PASSWORD` uses `SecretStr` and `hide_input_in_errors=True` so raw passwords do not appear in string representations or validation errors. `LOG_LEVEL` normalizes `None`, empty strings, and whitespace-only strings to `INFO`.

| Variable | Required | Default | Purpose |
| :--- | :--- | :--- | :--- |
| `KAFKA_CLUSTER_ID` | Yes (Compose) | None | Fixed KRaft cluster identifier for `broker`. |
| `KAFKA_HOST_PORT` | Yes (Compose) | None | Host port bound on `127.0.0.1` and mapped to container port `9092`. |
| `KAFKA_BOOTSTRAP_SERVERS` | Yes | None | Kafka bootstrap address for clients and `PLAINTEXT_HOST` advertised listener. |
| `KAFKA_TOPIC` | Yes | None | Main event topic name (`ride-events`). |
| `KAFKA_DLQ_TOPIC` | Yes | None | Dead-letter topic name (`ride-events-dlq`). |
| `POSTGRES_HOST` | No | `127.0.0.1` | Host address for PostgreSQL bindings and connections. |
| `POSTGRES_HOST_PORT` | Yes | None | Host port mapped to container port `5432` (integer from `1` to `65535`). |
| `POSTGRES_DB` | Yes | None | PostgreSQL database name. |
| `POSTGRES_USER` | Yes | None | PostgreSQL user name. |
| `POSTGRES_PASSWORD` | Yes | None | PostgreSQL password wrapped in `SecretStr`. |
| `LOG_LEVEL` | No | `INFO` | One of `INFO`, `DEBUG`, `WARNING`, `ERROR`, or `CRITICAL`. |

## Repository layout

These committed files exist in the repository today:

- `compose.yaml` defines the `broker` and `postgres` Docker services with healthchecks and named volumes.
- `pyproject.toml` declares dependencies, tool settings, and the four CLI scripts (`ride-producer`, `ride-writer`, `ride-analytics`, and `ride-metrics`).
- `docs/assets/architecture.svg` stores the dark-themed architecture diagram embedded in this README.
- `src/live_ride_hailing_stream/config.py` defines the frozen `Settings` model and cached `get_settings()` factory.
- `tests/unit/test_config.py` tests secret masking, missing credentials, `LOG_LEVEL` normalization, ignored Docker variables, and port bounds.

To list the current source and test files in PowerShell, run:

```powershell
Get-ChildItem -Path src, tests -Recurse -File
```

These directories and modules are planned across Phases 1 through 4:

- `sql/` holds `001_init_schema.sql`, `002_indexes.sql`, and `003_explain_queries.sql`. Do not mount `002_indexes.sql` into container `initdb`.
- `src/live_ride_hailing_stream/domain/` holds pure modules without disk or network access (`events.py`, `state_machine.py`, and `windowing.py`).
- `src/live_ride_hailing_stream/producer/` holds `ride_producer.py`.
- `src/live_ride_hailing_stream/consumers/` holds `dlq.py`, `writer_consumer.py`, and `analytics_consumer.py`.
- `src/live_ride_hailing_stream/storage/` holds `postgres_repo.py` and `parquet_writer.py`.
- `src/live_ride_hailing_stream/observability/` holds `metrics.py`.
- `src/live_ride_hailing_stream/logging_config.py` configures structured logging.
- `scripts/` holds `seed_bulk_events.py` and `compare_row_vs_columnar.py`.
- `tests/integration/` holds tests that require running Docker services.
- `data/parquet/` and `data/benchmarks/` store local generated output and stay in `.gitignore`.
- `docs/` holds `data_contract.md` and `experiment_log.md`.

## Roadmap

### Phase 1 Kafka foundation and consumer groups

- [x] Create the project structure, Git setup, `.gitattributes`, `uv` environment (Python 3.13), and `compose.yaml` (`apache/kafka:4.4.0` and `postgres:18`).
- [x] Create topics `ride-events` (3 partitions, replication factor 1) and `ride-events-dlq` (1 partition, replication factor 1), and verify Kafka (`127.0.0.1:9092`) and PostgreSQL (`127.0.0.1:5432`) connections.
- [x] Implement fail-fast environment configuration in `src/live_ride_hailing_stream/config.py` with unit tests in `tests/unit/test_config.py`.
- [ ] Implement `logging_config.py`, `domain/events.py`, `domain/state_machine.py`, `producer/ride_producer.py`, `consumers/dlq.py`, and `consumers/writer_consumer.py` with structured logging and manual commits.
- [ ] Run a chaos drill with four consumers in `writer-group`, stop consumer 2 to observe a rebalance, verify `analytics-group` reads independently, and route one poison pill to `ride-events-dlq`.

### Phase 2 PostgreSQL durability and query indexing

- [ ] Create `order_events`, `orders_current_state`, and `order_status_conflicts` with `sql/001_init_schema.sql`.
- [ ] Implement ACID transactions, `ON CONFLICT DO NOTHING` on `event_id`, guarded updates, and manual offset commits in `storage/postgres_repo.py` and `consumers/writer_consumer.py`, with `tests/integration/test_postgres_repo_live.py`.
- [ ] Run a chaos drill with duplicate and out-of-order events (`CREATED` after `COMPLETED`) and confirm state remains intact.
- [ ] Benchmark `EXPLAIN ANALYZE` in DBeaver on tens of thousands of seeded rows before and after applying `sql/002_indexes.sql`.

### Phase 3 Event time, late data, and tumbling windows

- [ ] Build pure `domain/windowing.py` with unit tests to count completed trips per zone in 1-minute `event_time` windows with 20-second late-data tolerance.
- [ ] Build `consumers/analytics_consumer.py` under `analytics-group` to feed Kafka events into `domain/windowing.py` with manual commits.
- [ ] Run a chaos drill comparing processing-time and event-time aggregations when late events arrive.

### Phase 4 Parquet archival and observability

- [ ] Build `storage/parquet_writer.py` to write event batches to `data/parquet/` using `pyarrow` and `tzdata` with Snappy or Zstd compression.
- [ ] Run `scripts/compare_row_vs_columnar.py` to compare file size and single-column aggregation speed between PostgreSQL and Parquet.
- [ ] Build `observability/metrics.py` to report freshness, volume per minute, and consumer lag per group.
- [ ] Connect `ride-events` to Spark Structured Streaming as an optional follow-up after Phases 1 through 4 pass.
