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
        String identity = identity(settings, candle.eventId());
        String eventId = stableId("event", identity);
        String recommendationId = stableId("recommendation", identity);
        long processingTimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - processingStarted);
        var payload = new Recommendation(recommendationId, candle.eventId(), candle.runId(),
                settings.platformKey(), settings.strategyId, settings.accountId, settings.groupId,
                candle.ticker(), candle.sequenceNumber(), decision.signal(), decision.confidence(), decision.quantity(),
                decision.dataQuality(), decision.reason(), processingTimeMs, decision.metadata());
        return new Envelope<>(eventId, RECOMMENDATION_CREATED, SCHEMA_VERSION, Instant.now().toString(),
                candle.correlationId(), candle.eventId(), settings.serviceName, payload);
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
}
