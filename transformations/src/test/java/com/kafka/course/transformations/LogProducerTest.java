package com.kafka.course.transformations;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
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
    void generatedEventHasExpectedSchemaLessPayload() throws Exception {
        JsonNode event = MAPPER.readTree(MAPPER.writeValueAsString(LogProducer.generateLogMessage()));
        assertFalse(event.has("schema"));
        assertEquals(Set.of("level", "message", "timestamp", "email"), fieldNames(event));
        assertTrue(event.path("level").isTextual());
        assertTrue(event.path("message").isTextual());
        assertTrue(event.path("timestamp").isIntegralNumber());
        assertEquals("user@example.com", event.path("email").asText());
        assertNotNull(event.get("timestamp"));
    }

    @Test
    void generatedLogValuesAndMillisecondTimestampAreValid() {
        long now = System.currentTimeMillis();
        for (int i = 0; i < 50; i++) {
            JsonNode event = LogProducer.generateLogMessage();
            assertTrue(LEVELS.contains(event.path("level").asText()));
            assertTrue(MESSAGES.contains(event.path("message").asText()));
            long ageMillis = now - event.path("timestamp").asLong();
            assertTrue(ageMillis >= 299_000 && ageMillis <= 601_000, "age=" + ageMillis);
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
        for (var record : producer.history()) {
            JsonNode event = MAPPER.readTree(record.value());
            assertFalse(event.has("schema"));
            assertEquals("user@example.com", event.path("email").asText());
        }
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

    private static Set<String> fieldNames(JsonNode object) {
        Set<String> names = new HashSet<>();
        object.fieldNames().forEachRemaining(names::add);
        return names;
    }

    private static MockProducer<String, String> mockProducer() {
        return new MockProducer<>(true, new StringSerializer(), new StringSerializer());
    }
}
