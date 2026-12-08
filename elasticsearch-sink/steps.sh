# ----------------------------------------------------------------------------------------
# ▶ Equivalent Makefile command: make up

# Start all Docker services (Kafka, Zookeeper, Kafka Connect, Elasticsearch, etc.)
docker compose up --build

# ----------------------------------------------------------------------------------------
# ▶ Equivalent Makefile command: make produce

# Build and run the Java Kafka producer; Maven resolves pinned dependencies.
# Sends structured JSON log messages to Kafka topic "logs"
docker compose --profile producer run --rm java-producer

# ----------------------------------------------------------------------------------------
# ▶ Equivalent Makefile command: make deploy-connector

# Deploy the Elasticsearch Sink Connector to Kafka Connect via REST API
# It reads messages from Kafka topic "logs" and indexes them into Elasticsearch
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "elasticsearch-sink-connector",
    "config": {
      "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
      "tasks.max": "1",
      "topics": "logs",
      "connection.url": "http://elasticsearch:9200",
      "key.ignore": "true",
      "schema.ignore": "false",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter.schemas.enable": "true",
      "behavior.on.null.values": "ignore"
    }
  }'

# ----------------------------------------------------------------------------------------

#  Link to Elasticsearch dashboard: http://localhost:5601/app/dev_tools#/console

# Paste this command:
GET /logs/_search

# ----------------------------------------------------------------------------------------
# ▶ Stop and remove Docker containers and volumes
# Shuts down all running containers and removes their associated volumes.
docker compose down -v
# ----------------------------------------------------------------------------------------
