# Kafka Connect error reporting

This local exercise produces a Kafka Connect JSON record to the `logs` topic
and demonstrates record-level error handling and dead-letter queue (DLQ)
configuration with the Elasticsearch sink.

## Run the exercise

Requirements: Docker Compose. For a host-run producer, use Java 17 or newer
and Maven instead.

1. Start the local stack with `docker compose up --build`.
2. Compile and run the Java producer with the opt-in Compose profile:

   ```sh
   docker compose --profile producer run --rm java-producer
   ```

   Alternatively, from this directory run `mvn compile exec:java` if Maven
   and Java 17+ are installed on the host.

3. Use the connector creation and status commands in [`steps.sh`](./steps.sh).
   Inspect indexed records through Kibana at
   `http://localhost:5601/app/dev_tools#/console`.

The producer uses the official Kafka Java client and Jackson. It sends a
`schema`/`payload` envelope matching Kafka Connect's JSON converter format:
`log_message` has optional `level` and `message` strings and an optional
double `timestamp`. Values are selected from the same random log message
catalog used by this exercise, and timestamps are 300–600 seconds in the
past. The default run sends one record, flushes the batch, and waits one
second before closing.

Producer settings are `batch.size=16384`, `linger.ms=10`, and `acks=all`;
the bootstrap server is `localhost:9093`. Kafka delivery errors surface
rather than being silently ignored. Maven dependencies are managed by the
repository's parent [`pom.xml`](../pom.xml).

## Operational limits

This is a local learning environment, not a production deployment. The
Compose stack uses a single Kafka broker, plaintext listeners, and
single-replica Connect internal topics. Its Elasticsearch and Connect
services are likewise configured for local use without authentication.
`acks=all` does not provide replication durability on a single-broker
cluster.

The DLQ only applies to eligible record-processing failures; it does not
recover every connector, task, worker, or source failure. Monitor connector
and task status, worker logs, consumer lag, and DLQ volume, and decide how
failed records will be corrected and replayed. The DLQ topic's replication
factor is one in this demo.

The `docker compose down -v` command shown near the end of `steps.sh` deletes
the stack's persisted volumes and local Elasticsearch data. Run it only when
you intentionally want to discard that state.
