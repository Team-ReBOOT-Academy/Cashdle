package it.cashdle;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;

import tools.jackson.databind.JsonNode;

import static it.cashdle.PlatformEvents.CANDLE_CLOSED;
import static it.cashdle.PlatformEvents.SCHEMA_VERSION;

record ClosedCandle(String eventId, String correlationId, String runId, String ticker, long sequenceNumber,
                    Instant candleTime, LocalDate tradingDate, String sessionPhase, String timeframe, int lotSize,
                    BigDecimal high, BigDecimal low, BigDecimal close) {
    static ClosedCandle fromJson(JsonNode event) {
        require(event != null && event.isObject(), "envelope");
        String eventId = requiredText(event, "eventId");
        String correlationId = requiredText(event, "correlationId");
        require(CANDLE_CLOSED.equals(requiredText(event, "eventType")), "eventType");
        require(SCHEMA_VERSION.equals(requiredText(event, "schemaVersion")), "schemaVersion");
        validateTime(event, "occurredAt");
        require(event.has("causationId"), "causationId");
        if (!event.get("causationId").isNull()) {
            requiredText(event, "causationId");
        }
        requiredText(event, "producer");

        JsonNode payload = event.path("payload");
        require(payload.isObject(), "payload");
        String runId = requiredText(payload, "runId");
        requiredText(payload, "groupId");
        JsonNode instrument = payload.path("instrument");
        require(instrument.isObject(), "instrument");
        String ticker = requiredText(instrument, "ticker");
        require(instrument.path("figi").isString(), "figi");
        requiredText(instrument, "currency");
        long lotSize = requiredInteger(instrument, "lotSize");
        require(lotSize > 0 && lotSize <= Integer.MAX_VALUE, "lotSize");

        String timeframe = requiredText(payload, "timeframe");
        long sequenceNumber = requiredInteger(payload, "sequenceNumber");
        require(sequenceNumber >= 0, "sequenceNumber");
        Instant candleTime = validateTime(payload, "candleTime");
        // Historical candle messages may lack the session fields.
        LocalDate tradingDate = null;
        if (payload.has("tradingDate")) {
            String date = requiredText(payload, "tradingDate");
            try {
                tradingDate = LocalDate.parse(date);
            } catch (DateTimeParseException error) {
                throw new InvalidCandle("tradingDate");
            }
        }
        String phase = payload.has("sessionPhase") ? requiredText(payload, "sessionPhase") : null;
        BigDecimal open = validateDecimal(payload, "open");
        BigDecimal high = validateDecimal(payload, "high");
        BigDecimal low = validateDecimal(payload, "low");
        BigDecimal close = validateDecimal(payload, "close");
        require(low.signum() > 0 && low.compareTo(open.min(close)) <= 0
                && high.compareTo(open.max(close)) >= 0, "OHLC");
        require(requiredInteger(payload, "volume") >= 0, "volume");
        require(payload.path("isWarmup").isBoolean(), "isWarmup");
        return new ClosedCandle(eventId, correlationId, runId, ticker, sequenceNumber, candleTime,
                tradingDate, phase, timeframe, (int) lotSize, high, low, close);
    }

    private static String requiredText(JsonNode object, String field) {
        JsonNode value = object.path(field);
        require(value.isString() && !value.asString().isBlank(), field);
        return value.asString();
    }

    private static long requiredInteger(JsonNode object, String field) {
        JsonNode value = object.path(field);
        require(value.isIntegralNumber() && value.canConvertToLong(), field);
        return value.asLong();
    }

    private static Instant validateTime(JsonNode object, String field) {
        String value = requiredText(object, field);
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException error) {
            throw new InvalidCandle(field);
        }
    }

    private static BigDecimal validateDecimal(JsonNode object, String field) {
        String value = requiredText(object, field);
        try {
            return new BigDecimal(value);
        } catch (NumberFormatException error) {
            throw new InvalidCandle(field);
        }
    }

    private static void require(boolean valid, String field) {
        if (!valid) {
            throw new InvalidCandle(field);
        }
    }

    static final class InvalidCandle extends IllegalArgumentException {
        InvalidCandle(String field) {
            super(field);
        }
    }
}
