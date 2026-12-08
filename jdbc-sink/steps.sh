# ----------------------------------------------------------------------------------------

# ▶ Start Docker containers with rebuild
# Builds images (if needed) and starts all services defined in the docker-compose.yml file.
docker compose up --build 

# ----------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------

# Create 'logs' table in Postgres
# → Equivalent: make create-table
docker exec -i postgres psql -U kafka -d kafkadb \
  -c 'CREATE TABLE IF NOT EXISTS logs (level TEXT, message TEXT, timestamp DOUBLE PRECISION);'

# ----------------------------------------------------------------------------------------

# Deploy JDBC Sink connector
# → Equivalent: make deploy-connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "jdbc-sink-connector",
    "config": {
      "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      "topics": "logs",
      "connection.url": "jdbc:postgresql://postgres:5432/kafkadb",
      "connection.user": "kafka",
      "connection.password": "kafka",
      "insert.mode": "insert",
      "pk.mode": "none",
      "delete.enabled": "false",
      "auto.create": "false",
      "auto.evolve": "false",
      "table.name.format": "logs",
      "key.ignore": "true",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter.schemas.enable": "true"
    }
  }'

# ----------------------------------------------------------------------------------------

# Produce sample Kafka messages
# → Equivalent: make produce
docker compose --profile producer run --rm java-producer

# ----------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------

# Query data from 'logs' table
# → Equivalent: make view-logs
docker exec -i postgres psql -U kafka -d kafkadb -c 'SELECT * FROM logs;'

# ----------------------------------------------------------------------------------------
# ▶ Stop and remove Docker containers and volumes
# Shuts down all running containers and removes their associated volumes.
docker compose down -v
# ----------------------------------------------------------------------------------------
