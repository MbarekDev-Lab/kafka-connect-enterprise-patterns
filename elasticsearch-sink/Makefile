# Makefile to automate Kafka Connect → Elasticsearch Sink setup with Bitnami/Confluent stack

CONNECTOR_NAME := elasticsearch-sink-connector

# ----------------------------------------------------------------------------------------
# Produce structured log messages into Kafka topic
produce:
	docker compose --profile producer run --rm java-producer
	@echo "✅ Log messages sent to Kafka topic."

# ----------------------------------------------------------------------------------------
# Deploy Elasticsearch Sink Connector
deploy-connector:
	echo '{ \
	  "name": "$(CONNECTOR_NAME)", \
	  "config": { \
	    "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector", \
	    "tasks.max": "1", \
	    "topics": "logs", \
	    "connection.url": "http://elasticsearch:9200", \
	    "key.ignore": "true", \
	    "schema.ignore": "false", \
	    "value.converter": "org.apache.kafka.connect.json.JsonConverter", \
	    "value.converter.schemas.enable": "true", \
	    "behavior.on.null.values": "ignore" \
	  } \
	}' | \
	curl -X POST http://localhost:8083/connectors \
	     -H "Content-Type: application/json" \
	     -d @-
	@echo "✅ Elasticsearch Sink connector deployed."

# ----------------------------------------------------------------------------------------
# Start Docker containers with rebuild
up:
	docker compose up --build -d
	@echo "✅ Docker containers started."

# ----------------------------------------------------------------------------------------
# Stop and remove Docker containers and volumes
down:
	docker compose down -v
	@echo "✅ Docker containers and volumes removed."

# ----------------------------------------------------------------------------------------
# Clean up connector from Kafka Connect
delete-connector:
	curl -X DELETE http://localhost:8083/connectors/$(CONNECTOR_NAME)
	@echo "🗑️  Connector '$(CONNECTOR_NAME)' removed."

# ----------------------------------------------------------------------------------------
# Full setup workflow
all: produce deploy-connector
	@echo "✅ All steps completed successfully."

.PHONY: produce deploy-connector up down all delete-connector
