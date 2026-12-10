package it.cashdle;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

final class PlatformEvents {
    static final String SCHEMA_VERSION = "1.0";
    static final String REGISTRATION_REQUEST = "account.registration.request";
    static final String REGISTRATION_RESULT = "account.registration.result";
    static final String HEARTBEAT = "account.service.heartbeat";
    static final String CANDLE_CLOSED = "market.candle.closed";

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

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Candle(String runId, String groupId, Instrument instrument, String timeframe,
                  Long sequenceNumber, String candleTime, String tradingDate, String sessionPhase,
                  String open, String high, String low, String close, Long volume, Boolean isWarmup) {
        boolean hasLogFields() {
            return runId != null && !runId.isBlank() && instrument != null
                    && instrument.ticker() != null && !instrument.ticker().isBlank()
                    && sequenceNumber != null;
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Instrument(String ticker, String figi, String currency, Integer lotSize) {
    }
}
