package it.cashdle;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

final class PlatformEvents {
    static final String SCHEMA_VERSION = "1.0";
    static final String REGISTRATION_REQUEST = "account.registration.request";
    static final String REGISTRATION_RESULT = "account.registration.result";
    static final String HEARTBEAT = "account.service.heartbeat";
    static final String CANDLE_CLOSED = "market.candle.closed";
    static final String RECOMMENDATION_CREATED = "strategy.recommendation.created";

    private PlatformEvents() {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Envelope<T>(String eventId, String eventType, String schemaVersion,
                       String occurredAt, String correlationId, String causationId,
                       String producer, T payload) {
        static <T> Envelope<T> create(String eventType, String producer, T payload) {
            String id = UUID.randomUUID().toString();
            return new Envelope<>(id, eventType, SCHEMA_VERSION, Instant.now().toString(),
                    id, null, producer, payload);
        }

        boolean matches(String expectedType) {
            return expectedType.equals(eventType) && SCHEMA_VERSION.equals(schemaVersion)
                    && eventId != null && !eventId.isBlank()
                    && occurredAt != null && !occurredAt.isBlank()
                    && correlationId != null && !correlationId.isBlank()
                    && producer != null && !producer.isBlank()
                    && payload != null;
        }
    }

    record RegistrationRequest(String secretKey, String accountId, String accountName,
                               String groupId, String strategyId, String strategyName,
                               String serviceName) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record RegistrationResult(String secretKey, String accountId, String groupId,
                              String strategyId, String serviceName, String status, String reason) {
        boolean isFor(KafkaSettings settings) {
            return settings.platformKey().equals(secretKey) && settings.accountId.equals(accountId)
                    && settings.groupId.equals(groupId) && settings.strategyId.equals(strategyId)
                    && settings.serviceName.equals(serviceName);
        }
    }

    record Heartbeat(String secretKey, String accountId, String groupId, String strategyId,
                     String serviceName, String instanceId, String status, String startedAt,
                     String sentAt, long processedCandles, long publishedRecommendations,
                     Long lastProcessedSequenceNumber, HeartbeatMetadata metadata) {
    }

    record HeartbeatMetadata(String appVersion, List<String> candleTopics) {
    }

    record Recommendation(String recommendationId, String sourceEventId, String runId,
                          String secretKey, String strategyId, String accountId, String groupId,
                          String instrument, long sequenceNumber, String signal, int confidence,
                          int suggestedQuantity, String dataQuality, String reason,
                          long processingTimeMs, Map<String, Object> metadata) {
    }
}
