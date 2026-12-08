# Kafka Connect Elasticsearch sink

This local exercise runs Kafka Connect with the prebuilt Confluent
Elasticsearch Sink Connector. The Java producer writes to Kafka; Kafka
Connect consumes the `logs` topic and indexes records in Elasticsearch.

The connector bundled in `plugins/` is version 11.1.0 and declares support for
Elasticsearch 7.x. The Compose stack therefore uses Elasticsearch and Kibana
7.17.28. Keep those versions compatible if changing either image.

## Run the exercise

1. Start the stack with `docker compose up --build`.
2. In another terminal, build and run the Java producer through Compose:

   ```sh
   docker compose --profile producer run --rm java-producer
   ```

3. Create the connector using the command in `steps.sh` or `make
   deploy-connector`.
4. Check `http://localhost:8083/connectors/elasticsearch-sink-connector/status`
   and inspect the `logs` index in Kibana at `http://localhost:5601`.

The producer emits a Kafka Connect JSON envelope with a schema and payload.
The connector's JSON converter must remain configured to read that envelope.
The `error-reporting/` exercise demonstrates record-level DLQ handling.
The producer is an opt-in Compose profile, so starting the regular stack does
not send records automatically. Alternatively, run `mvn compile exec:java`
from this directory with Java 17+ and Maven installed on the host.

This is a course environment, not a production deployment: Kafka uses one
broker and replication factor 1, and the Compose services disable
authentication. Do not use it to store production data.
