package com.kafka.course.errorreporting;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.logging.Logger;

public final class LogProducer {
    private static final Logger LOGGER = Logger.getLogger(LogProducer.class.getName());
    private static final String BOOTSTRAP_SERVERS =
            System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093");
    static final String TOPIC = "logs";
    private static final int NUM_BATCHES = 1;
    private static final int BATCH_SIZE = 1;
    private static final long BATCH_PAUSE_MILLIS = 1_000;

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final ObjectNode LOG_SCHEMA = createLogSchema();

    private static final List<LogTemplate> LOG_TEMPLATES = List.of(
            new LogTemplate("INFO", List.of(
                    "User login successful",
                    "Database connection established",
                    "Service started",
                    "Payment processed")),
            new LogTemplate("WARNING", List.of(
                    "Service stopped",
                    "Payment may not have been processed")),
            new LogTemplate("ERROR", List.of(
                    "User login failed",
                    "Database connection failed",
                    "Payment failed")),
            new LogTemplate("DEBUG", List.of(
                    "Debugging user login flow",
                    "Debugging database connection"))
    );

    private LogProducer() {
    }

    public static void main(String[] args) throws JsonProcessingException,
            ExecutionException, InterruptedException {
        try (Producer<String, String> producer = new KafkaProducer<>(producerProperties())) {
            sendLogBatches(producer, OBJECT_MAPPER, TOPIC, NUM_BATCHES, BATCH_SIZE, BATCH_PAUSE_MILLIS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw exception;
        }
    }

    static Properties producerProperties() {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.BATCH_SIZE_CONFIG, 16_384);
        properties.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        return properties;
    }

    static void sendLogBatches(
            Producer<String, String> producer,
            ObjectMapper objectMapper,
            String topic,
            int numBatches,
            int batchSize,
            long batchPauseMillis)
            throws JsonProcessingException, ExecutionException, InterruptedException {
        for (int batch = 0; batch < numBatches; batch++) {
            LOGGER.info("Sending batch " + (batch + 1) + "/" + numBatches);
            List<Future<RecordMetadata>> deliveries = new ArrayList<>(batchSize);
            for (int record = 0; record < batchSize; record++) {
                String value = objectMapper.writeValueAsString(generateStructuredMessage());
                deliveries.add(producer.send(new ProducerRecord<>(topic, value)));
            }

            producer.flush();
            for (Future<RecordMetadata> delivery : deliveries) {
                delivery.get();
            }
            Thread.sleep(batchPauseMillis);
        }
    }

    static ObjectNode generateStructuredMessage() {
        LogTemplate template = LOG_TEMPLATES.get(
                ThreadLocalRandom.current().nextInt(LOG_TEMPLATES.size()));
        String message = template.messages().get(
                ThreadLocalRandom.current().nextInt(template.messages().size()));
        double timestamp = System.currentTimeMillis() / 1_000.0
                - ThreadLocalRandom.current().nextDouble(300.0, 600.0);

        ObjectNode payload = OBJECT_MAPPER.createObjectNode()
                .put("level", template.level())
                .put("message", message)
                .put("timestamp", timestamp);
        ObjectNode structuredMessage = OBJECT_MAPPER.createObjectNode();
        structuredMessage.set("schema", LOG_SCHEMA.deepCopy());
        structuredMessage.set("payload", payload);
        return structuredMessage;
    }

    private static ObjectNode createLogSchema() {
        ArrayNode fields = OBJECT_MAPPER.createArrayNode();
        fields.add(schemaField("level"));
        fields.add(schemaField("message"));
        fields.add(OBJECT_MAPPER.createObjectNode()
                .put("type", "double")
                .put("optional", true)
                .put("field", "timestamp"));

        ObjectNode schema = OBJECT_MAPPER.createObjectNode()
                .put("type", "struct")
                .put("optional", false)
                .put("name", "log_message");
        schema.set("fields", fields);
        return schema;
    }

    private static ObjectNode schemaField(String name) {
        return OBJECT_MAPPER.createObjectNode()
                .put("type", "string")
                .put("optional", true)
                .put("field", name);
    }

    private record LogTemplate(String level, List<String> messages) {
    }
}
