package com.kafka.course.errorreporting;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LogProducerTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Set<String> LEVELS = Set.of("INFO", "WARNING", "ERROR", "DEBUG");
    private static final Set<String> MESSAGES = Set.of(
            "User login successful", "Database connection established", "Service started",
            "Payment processed", "Service stopped", "Payment may not have been processed",
            "User login failed", "Database connection failed", "Payment failed",
            "Debugging user login flow", "Debugging database connection");

    @Test
    void generatedEnvelopeHasConnectSchemaAndExpectedPayload() throws Exception {
        JsonNode envelope = MAPPER.readTree(
                MAPPER.writeValueAsString(LogProducer.generateStructuredMessage()));
        JsonNode schema = envelope.path("schema");
        assertEquals("struct", schema.path("type").asText());
        assertEquals("log_message", schema.path("name").asText());
        assertTrue(schema.path("optional").isBoolean());
        assertFalse(schema.path("optional").asBoolean());

        JsonNode fields = schema.path("fields");
        assertEquals(3, fields.size());
        assertSchemaField(fields.get(0), "level", "string");
        assertSchemaField(fields.get(1), "message", "string");
        assertSchemaField(fields.get(2), "timestamp", "double");

        JsonNode payload = envelope.path("payload");
        assertEquals(Set.of("level", "message", "timestamp"), fieldNames(payload));
        assertTrue(payload.path("level").isTextual());
        assertTrue(payload.path("message").isTextual());
        assertTrue(payload.path("timestamp").isNumber());
    }

    @Test
    void generatedLogValuesAndRelativeTimestampAreValid() {
        for (int i = 0; i < 50; i++) {
            JsonNode payload = LogProducer.generateStructuredMessage().path("payload");
            assertTrue(LEVELS.contains(payload.path("level").asText()));
            assertTrue(MESSAGES.contains(payload.path("message").asText()));
            double ageSeconds = System.currentTimeMillis() / 1_000.0
                    - payload.path("timestamp").asDouble();
            assertTrue(ageSeconds >= 299.0 && ageSeconds <= 601.0, "age=" + ageSeconds);
        }
    }

    @Test
    void producerPropertiesRetainRequiredSettings() {
        Properties properties = LogProducer.producerProperties();
        assertEquals("all", properties.get(ProducerConfig.ACKS_CONFIG));
        assertEquals(16_384, properties.get(ProducerConfig.BATCH_SIZE_CONFIG));
        assertEquals(10, properties.get(ProducerConfig.LINGER_MS_CONFIG));
    }

    @Test
    void dispatchesEveryRecordToRequestedTopic() throws Exception {
        MockProducer<String, String> producer = mockProducer();
        assertEquals("logs", LogProducer.TOPIC);
        LogProducer.sendLogBatches(producer, MAPPER, LogProducer.TOPIC, 2, 3, 0);

        assertEquals(6, producer.history().size());
        assertTrue(producer.history().stream().allMatch(record -> record.topic().equals("logs")));
        assertTrue(producer.history().stream().allMatch(record -> {
            try {
                return MAPPER.readTree(record.value()).has("schema");
            } catch (JsonProcessingException exception) {
                return false;
            }
        }));
    }

    @Test
    void serializationAndSendFailuresPropagate() {
        MockProducer<String, String> serializationProducer = mockProducer();
        ObjectMapper failingMapper = new ObjectMapper() {
            @Override
            public String writeValueAsString(Object value) throws JsonProcessingException {
                throw new JsonProcessingException("forced serialization failure") { };
            }
        };
        assertThrows(JsonProcessingException.class, () -> LogProducer.sendLogBatches(
                serializationProducer, failingMapper, "logs", 1, 1, 0));
        assertTrue(serializationProducer.history().isEmpty());

        MockProducer<String, String> failedProducer = mockProducer();
        RuntimeException failure = new RuntimeException("forced send failure");
        failedProducer.sendException = failure;
        assertSame(failure, assertThrows(RuntimeException.class, () -> LogProducer.sendLogBatches(
                failedProducer, MAPPER, "logs", 1, 1, 0)));
    }

    private static void assertSchemaField(JsonNode field, String name, String type) {
        assertEquals(name, field.path("field").asText());
        assertEquals(type, field.path("type").asText());
        assertTrue(field.path("optional").asBoolean());
    }

    private static Set<String> fieldNames(JsonNode object) {
        java.util.Set<String> names = new java.util.HashSet<>();
        object.fieldNames().forEachRemaining(names::add);
        return names;
    }

    private static MockProducer<String, String> mockProducer() {
        return new MockProducer<>(true, new StringSerializer(), new StringSerializer());
    }
}
