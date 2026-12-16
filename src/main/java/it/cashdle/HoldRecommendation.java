package it.cashdle;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static it.cashdle.PlatformEvents.*;

final class HoldRecommendation {
    private HoldRecommendation() {
    }

    static Envelope<Recommendation> create(ClosedCandle candle, KafkaSettings settings,
                                            long processingStarted, boolean outOfOrder) {
        // Derive both IDs from the source so a retry uses the same identities.
        String identity = settings.accountId + "\n" + settings.strategyId + "\n" + candle.eventId();
        String eventId = stableId("event", identity);
        String recommendationId = stableId("recommendation", identity);
        String dataQuality = outOfOrder ? "DEGRADED" : "OK";
        String reason = outOfOrder ? "Свеча пришла вне порядка. Сделка не требуется."
                : "Проверка сквозной обработки свечи. Сделка не требуется.";
        long processingTimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - processingStarted);
        var payload = new Recommendation(recommendationId, candle.eventId(), candle.runId(),
                settings.platformKey(), settings.strategyId, settings.accountId, settings.groupId,
                candle.ticker(), candle.sequenceNumber(), "HOLD", 0, 0,
                dataQuality, reason, processingTimeMs, Map.of());
        return new Envelope<>(eventId, RECOMMENDATION_CREATED, SCHEMA_VERSION, Instant.now().toString(),
                candle.correlationId(), candle.eventId(), settings.serviceName, payload);
    }

    private static String stableId(String kind, String identity) {
        return UUID.nameUUIDFromBytes((kind + "\n" + identity).getBytes(StandardCharsets.UTF_8)).toString();
    }
}
