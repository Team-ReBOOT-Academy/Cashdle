package it.cashdle;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static it.cashdle.PlatformEvents.*;

final class RecommendationMessage {
    private RecommendationMessage() {
    }

    static Envelope<Recommendation> create(ClosedCandle candle, KafkaSettings settings,
                                            long processingStarted, OpeningRangeReclaim.Decision decision) {
        return prepare(candle, settings, processingStarted, decision).forKafka(settings);
    }

    static Prepared prepare(ClosedCandle candle, KafkaSettings settings,
                            long processingStarted, OpeningRangeReclaim.Decision decision) {
        String identity = identity(settings, candle.eventId());
        return new Prepared(stableId("event", identity), stableId("recommendation", identity),
                candle.eventId(), candle.correlationId(), candle.runId(), candle.ticker(), candle.sequenceNumber(),
                Instant.now().toString(), TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - processingStarted),
                decision);
    }

    static String recommendationId(KafkaSettings settings, String sourceEventId) {
        return stableId("recommendation", identity(settings, sourceEventId));
    }

    private static String identity(KafkaSettings settings, String sourceEventId) {
        return settings.accountId + "\n" + settings.strategyId + "\n" + sourceEventId;
    }

    private static String stableId(String kind, String identity) {
        return UUID.nameUUIDFromBytes((kind + "\n" + identity).getBytes(StandardCharsets.UTF_8)).toString();
    }

    record Prepared(String eventId, String recommendationId, String sourceEventId, String correlationId,
                    String runId, String ticker, long sequenceNumber, String occurredAt,
                    long processingTimeMs, OpeningRangeReclaim.Decision decision) {
        Envelope<Recommendation> forKafka(KafkaSettings settings) {
            var payload = new Recommendation(recommendationId, sourceEventId, runId,
                    settings.platformKey(), settings.strategyId, settings.accountId, settings.groupId,
                    ticker, sequenceNumber, decision.signal(), decision.confidence(), decision.quantity(),
                    decision.dataQuality(), decision.reason(), processingTimeMs, decision.metadata());
            return new Envelope<>(eventId, RECOMMENDATION_CREATED, SCHEMA_VERSION, occurredAt,
                    correlationId, sourceEventId, settings.serviceName, payload);
        }
    }
}
