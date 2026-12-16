package it.cashdle;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.*;

class HoldRecommendationTest {
    private final JsonMapper json = JsonMapper.builder().build();
    private static final OpeningRangeReclaim.Decision HOLD = new OpeningRangeReclaim.Decision(
            "HOLD", BigDecimal.ZERO, 0, "OK", "Проверка сквозной обработки свечи. Сделка не требуется.", Map.of());

    @Test
    void convertsCandleToContractMessage() throws IOException {
        var candle = ClosedCandle.fromJson(fixture("candle"));
        var recommendation = RecommendationMessage.create(candle, settings(), System.nanoTime(), HOLD);
        ObjectNode actual = (ObjectNode) json.readTree(json.writeValueAsString(recommendation));
        ObjectNode expected = fixture("hold-recommendation");
        ObjectNode payload = (ObjectNode) actual.get("payload");
        assertDoesNotThrow(() -> Instant.parse(actual.get("occurredAt").asString()));
        assertTrue(payload.get("processingTimeMs").isIntegralNumber());
        assertTrue(payload.get("processingTimeMs").asLong() >= 0);
        actual.set("occurredAt", expected.get("occurredAt"));
        payload.set("processingTimeMs", expected.get("payload").get("processingTimeMs"));
        assertEquals(expected, actual);
        assertNotEquals(candle.eventId(), recommendation.eventId());
    }

    @Test
    void retryKeepsBothIdsAndOutOfOrderCandleStillReceivesHold() throws IOException {
        var candle = ClosedCandle.fromJson(fixture("candle"));
        var first = RecommendationMessage.create(candle, settings(), System.nanoTime(), HOLD);
        var retried = RecommendationMessage.create(candle, settings(), System.nanoTime(),
                OpeningRangeReclaim.Decision.degraded("Свеча пришла вне порядка."));
        assertEquals(first.eventId(), retried.eventId());
        assertEquals(first.payload().recommendationId(), retried.payload().recommendationId());
        assertEquals("DEGRADED", retried.payload().dataQuality());
        assertEquals("HOLD", retried.payload().signal());
    }

    @Test
    void rejectsMissingEnvelopeFieldAndWrongJsonTypes() throws IOException {
        ObjectNode missingField = fixture("candle");
        missingField.remove("causationId");
        assertThrows(ClosedCandle.InvalidCandle.class, () -> ClosedCandle.fromJson(missingField));

        ObjectNode candle = fixture("candle");
        ObjectNode payload = (ObjectNode) candle.get("payload");
        payload.put("sequenceNumber", "51");
        assertThrows(ClosedCandle.InvalidCandle.class, () -> ClosedCandle.fromJson(candle));
        payload.put("sequenceNumber", 51);
        payload.put("close", 281.40);
        assertThrows(ClosedCandle.InvalidCandle.class, () -> ClosedCandle.fromJson(candle));
    }

    @Test
    void acceptsHistoricalCandleWithoutSessionFields() throws IOException {
        ObjectNode candle = fixture("candle");
        ObjectNode payload = (ObjectNode) candle.get("payload");
        payload.remove("tradingDate");
        payload.remove("sessionPhase");
        assertEquals(51, ClosedCandle.fromJson(candle).sequenceNumber());
    }

    private ObjectNode fixture(String name) throws IOException {
        try (var input = getClass().getResourceAsStream("/events/" + name + ".json")) {
            return (ObjectNode) json.readTree(input);
        }
    }

    private KafkaSettings settings() {
        var env = new StandardEnvironment();
        env.getPropertySources().addFirst(new MapPropertySource("test", Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092", "KAFKA_GROUP_ID", "cashdle-test",
                "KAFKA_SECURITY_PROTOCOL", "PLAINTEXT", "KAFKA_USERNAME", "EXAMPLE-NOT-A-REAL-KEY",
                "ACCOUNT_ID", "student-test", "ACCOUNT_NAME", "Test Student", "GROUP_ID", "group-test",
                "CANDLE_TOPIC", "market.candle.test", "STRATEGY_ID", "cashdle-opening-range-reclaim")));
        return new KafkaSettings(env, "cashdle-test");
    }
}
