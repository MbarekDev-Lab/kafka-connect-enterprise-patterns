# Kafka Connect configurations in Java with Maven Repository

This repository is a collection of local Kafka Connect exercises, not a
production-ready connector implementation. The connectors are supplied by
Kafka Connect distributions or prebuilt plugins; this repository contains no
custom Java/Scala `SourceConnector`, `SinkConnector`, `SourceTask`, `SinkTask`,
or custom SMT classes.

The standalone Kafka producers in `error-reporting/`, `elasticsearch-sink/`,
`jdbc-sink/`, `transformations/`, and their Confluent variants are Java 17
applications using `kafka-clients` and Jackson. Their dependencies and
versions are managed by the root Maven parent. Start the relevant Compose
stack, then run `docker compose --profile producer run --rm java-producer`
from the module directory, or use `mvn compile exec:java` with a local Java
17+ and Maven installation. The producer profile is opt-in and does not run
when the infrastructure stack starts normally.

## Modules

| Directory | Role in a Connect pipeline |
| --- | --- |
| `file-source/` | A file source reads lines and emits source records to Kafka. Its source offsets identify progress in the file; a restart resumes from the committed offset when that offset store is retained. `FileStreamSource` is a teaching example, not a durable, rotated-file ingestion service. |
| `file-sink/` | A file sink consumes Kafka records and appends their values to a file. Kafka consumer offsets are committed by Connect after the sink's `put` processing; a crash between writing and committing can result in duplicate output. |
| `jdbc-sink/` | The JDBC sink consumes records and writes them to PostgreSQL. Delivery is not automatically exactly-once: use stable keys, a primary key, and `insert.mode=upsert` when idempotent retry behavior is required. The demo's `pk.mode=none` is intentionally simple and does not provide that guarantee. |
| `elasticsearch-sink/` | The Elasticsearch sink consumes Kafka records and indexes them. The included connector 11.1.0 declares Elasticsearch 7.x support; the compose stack is pinned to Elasticsearch 7.17.28 to match that requirement. |
| `error-reporting/` | Demonstrates Connect's record error handling and dead-letter queue (DLQ) configuration for a sink. `errors.tolerance=all` skips eligible record errors; it is not a substitute for monitoring, and DLQ records need an owner and replay/remediation process. |
| `transformations/` | Demonstrates built-in SMTs applied to records in the Connect worker before they reach a sink. SMTs are not standalone connectors and do not provide arbitrary multi-record processing. |
| `rest-api/` | Demonstrates managing connector configuration, status, tasks, and plugins through the Connect REST API. Validate connector configuration with `PUT /connector-plugins/{connector-type}/config/validate` before deployment where appropriate. |
| `standalone/` | Runs a single worker with a local connector configuration. It has no distributed worker coordination or Connect REST management endpoint; its local source offsets must be persisted separately. |
| `confluent/file-source/`, `confluent/file-sink/` | Confluent-image variants of the file source and sink exercises. Their task and offset semantics are the same as the corresponding root-level exercises. |
| `confluent/jdbc-sink/`, `confluent/elasticsearch-sink/` | Confluent-image variants using the JDBC and Elasticsearch sink plugins. JDBC source/sink task behavior is implemented by the vendored JDBC plugin; the Elasticsearch plugin here is a sink. |
| `confluent/transforms/`, `confluent/rest-api/`, `confluent/standalone/` | Parallel SMT, REST API, and single-worker exercises. Standalone still has no Connect REST endpoint. |
| `plugins/` | Vendored prebuilt Elasticsearch, JDBC, and FileStream plugin distributions and dependencies. These binaries are not maintained or tested as source code by this repository. |

## Connect lifecycle and operational model

- **Source task:** Connect validates connector configuration using the
  plugin's `ConfigDef`, calls `Connector.start()`, and uses
  `taskConfigs(maxTasks)` to assign work to `SourceTask` instances. Each task
  polls for records. Connect periodically persists source offsets to the
  worker's configured offset store after publishing records; a crash before
  the offset flush can cause replay. `stop()` must stop polling and release
  resources. This repository uses the built-in file source, so its task
  implementation and validation belong to the plugin, not this repository.
- **Sink task:** `SinkTask.open()` receives assigned topic partitions,
  and `put(records)` writes batches. Connect commits consumer offsets only
  after successful processing. External writes and Kafka commits are not one
  atomic transaction; retry-safe writes and idempotency are needed to handle
  crash windows.
- **Concurrency and scaling:** Connect may run multiple tasks concurrently
  across workers. A custom task must keep mutable state task-local or
  synchronized, and its external client must be safe for that task's use.
  `tasks.max` is only an upper bound; it does not guarantee parallelism.
- **Failures and DLQs:** Retry transient external-system failures with
  bounded backoff. Record-level conversion/SMT/sink errors can be routed to a
  DLQ when configured; connector/task failures and source-side errors are not
  all made recoverable by enabling a DLQ. Alert on failed tasks, retry rates,
  DLQ volume, and consumer lag, and define a replay procedure.
- **Validation and observability:** Plugin `ConfigDef` validation is surfaced
  through `PUT /connector-plugins/{connector-type}/config/validate`. Check
  `/connectors/{name}/status`, worker logs, JMX metrics, consumer lag, and DLQ
  records; a successful REST create response alone is not proof of a healthy
  data flow.

## Important limitations

These compose files use single Kafka brokers, replication factor `1`,
plaintext listeners, and in several exercises anonymous or disabled security.
They are suitable only for local learning. Production deployment requires a
multi-broker Kafka cluster, replicated internal Connect topics, TLS/SASL and
authorization, secret management, health/readiness checks, resource limits,
version-controlled connector configs, and an operational DLQ/replay policy.
The vendored connector versions also need a deliberate compatibility and
security upgrade plan before production use.
Several course cleanup commands use `docker compose down -v`, which deletes
named volumes. Do not use those commands if you need to keep local Kafka,
PostgreSQL, or Elasticsearch state.

The standalone examples persist their local offset file under `data/`, which
is mounted into the worker container. Removing that directory or changing the
file source can cause replay; back it up and treat it as state.
