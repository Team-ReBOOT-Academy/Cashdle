package it.cashdle;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class OpeningRangeReclaim {
    static final int WINDOW_SIZE = 15;
    private static final BigDecimal TWO = BigDecimal.valueOf(2);
    private static final ZoneId MOSCOW = ZoneId.of("Europe/Moscow");
    private static final String WARMUP = "MAIN_SESSION_WARMUP";
    private static final String MAIN = "MAIN_SESSION";
    private static final String FLATTEN = "FLATTEN";
    private static final String OUTSIDE = "OUTSIDE_MAIN_SESSION";
    private static final Set<String> PHASES = Set.of(WARMUP, MAIN, FLATTEN, OUTSIDE);
    private final Map<Stream, State> streams = new HashMap<>();

    Decision onCandle(ClosedCandle candle) {
        State state = streams.computeIfAbsent(new Stream(candle.runId(), candle.ticker()), key -> new State());
        LocalDate date = candle.tradingDate();
        String phase = candle.sessionPhase();
        if (date == null || phase == null || !PHASES.contains(phase) || !"1m".equals(candle.timeframe())
                || !date.equals(candle.candleTime().atZone(MOSCOW).toLocalDate())) {
            return Decision.degraded("Для стратегии нужны минутная свеча, торговая дата и известная фаза сессии.");
        }
        if (candle.sequenceNumber() <= state.lastSequence
                || (state.lastTime != null && !candle.candleTime().isAfter(state.lastTime))
                || (state.date != null && date.isBefore(state.date))) {
            return Decision.degraded("Свеча пришла вне порядка. Состояние стратегии не изменено.");
        }
        state.lastSequence = candle.sequenceNumber();
        state.lastTime = candle.candleTime();
        if (!date.equals(state.date)) {
            state.startDay(date);
        }
        state.remember(candle);

        if (state.mayHaveLong() && (state.mustClose || FLATTEN.equals(phase) || OUTSIDE.equals(phase))) {
            state.mustClose = true;
            return state.close(candle, "Завершение сессии: закрываем длинную позицию.");
        }
        if (!MAIN.equals(phase) && !WARMUP.equals(phase)) {
            return state.hold("В этой фазе новые позиции не открываются.");
        }

        if (state.range == null && !state.openingUnavailable) {
            state.collectOpening(candle, phase);
            if (!state.openingUnavailable) {
                return state.hold("Формируется диапазон открытия: " + state.openingCount + " из " + WINDOW_SIZE + ".");
            }
        }
        if (state.range == null) {
            return state.degraded("Нет непрерывной истории начала сессии. Входы на эту дату отключены.");
        }
        if (state.mayHaveLong()) {
            if (candle.close().compareTo(state.range.midpoint()) >= 0) {
                return state.close(candle, "Цена достигла середины диапазона открытия.");
            }
            if (candle.close().compareTo(state.range.low()) <= 0) {
                return state.close(candle, "Цена закрылась на нижней границе диапазона или ниже.");
            }
            return state.hold("Позиция удерживается: цель и условие выхода ещё не достигнуты.");
        }
        if (MAIN.equals(phase) && !state.entryAttempted && state.positionShares == 0
                && candle.low().compareTo(state.range.low()) < 0
                && candle.close().compareTo(state.range.low()) >= 0
                && candle.close().compareTo(state.range.midpoint()) < 0) {
            state.entryAttempted = true;
            state.pendingBuySequence = candle.sequenceNumber();
            return new Decision("BUY", new BigDecimal("0.60"), 1, "OK",
                    "Цена проколола нижнюю границу и закрылась внутри нижней половины диапазона.",
                    state.metadata());
        }
        return state.hold(state.entryAttempted ? "Попытка входа на эту торговую дату уже была."
                : "Условий для входа пока нет.");
    }

    void onPortfolioResult(String runId, String ticker, long sequence, int positionShares) {
        State state = streams.get(new Stream(runId, ticker));
        if (state == null || sequence <= state.lastResultSequence || sequence > state.lastSequence) {
            return;
        }
        state.lastResultSequence = sequence;
        state.positionShares = positionShares;
        if (state.pendingBuySequence <= sequence) {
            state.pendingBuySequence = -1;
        }
        if (!state.mayHaveLong()) {
            state.mustClose = false;
        }
    }

    Snapshot snapshot(String runId, String ticker) {
        State state = streams.get(new Stream(runId, ticker));
        return new Snapshot(List.copyOf(state.window), state.date, state.range, state.lastSequence,
                state.lastResultSequence, state.pendingBuySequence, state.lastTime, state.lastOpeningTime,
                state.openingCount, state.positionShares, state.entryAttempted, state.openingUnavailable,
                state.mustClose);
    }

    void restore(String runId, String ticker, Snapshot snapshot) {
        State state = new State();
        state.window.addAll(snapshot.window());
        state.date = snapshot.date();
        state.range = snapshot.range();
        state.lastSequence = snapshot.lastSequence();
        state.lastResultSequence = snapshot.lastResultSequence();
        state.pendingBuySequence = snapshot.pendingBuySequence();
        state.lastTime = snapshot.lastTime();
        state.lastOpeningTime = snapshot.lastOpeningTime();
        state.openingCount = snapshot.openingCount();
        state.positionShares = snapshot.positionShares();
        state.entryAttempted = snapshot.entryAttempted();
        state.openingUnavailable = snapshot.openingUnavailable();
        state.mustClose = snapshot.mustClose();
        streams.put(new Stream(runId, ticker), state);
    }

    record Snapshot(List<ClosedCandle> window, LocalDate date, Range range, long lastSequence,
                    long lastResultSequence, long pendingBuySequence, Instant lastTime, Instant lastOpeningTime,
                    int openingCount, int positionShares, boolean entryAttempted, boolean openingUnavailable,
                    boolean mustClose) {
    }

    record Decision(String signal, BigDecimal confidence, int quantity, String dataQuality,
                    String reason, Map<String, Object> metadata) {
        static Decision degraded(String reason) {
            return new Decision("HOLD", BigDecimal.ZERO, 0, "DEGRADED", reason, Map.of());
        }
    }

    private record Stream(String runId, String ticker) {
    }

    record Range(BigDecimal low, BigDecimal high, BigDecimal midpoint) {
    }

    private static final class State {
        private final ArrayDeque<ClosedCandle> window = new ArrayDeque<>();
        private LocalDate date;
        private Range range;
        private long lastSequence = -1;
        private long lastResultSequence = -1;
        private long pendingBuySequence = -1;
        private Instant lastTime;
        private Instant lastOpeningTime;
        private int openingCount;
        private int positionShares;
        private boolean entryAttempted;
        private boolean openingUnavailable;
        private boolean mustClose;

        void startDay(LocalDate newDate) {
            mustClose = mayHaveLong();
            date = newDate;
            window.clear();
            range = null;
            openingCount = 0;
            lastOpeningTime = null;
            entryAttempted = false;
            openingUnavailable = mustClose;
        }

        void collectOpening(ClosedCandle candle, String phase) {
            boolean missingStart = lastOpeningTime == null && !WARMUP.equals(phase);
            boolean minuteMissing = lastOpeningTime != null
                    && !Duration.between(lastOpeningTime, candle.candleTime()).equals(Duration.ofMinutes(1));
            if (missingStart || minuteMissing) {
                openingUnavailable = true;
                return;
            }
            lastOpeningTime = candle.candleTime();
            openingCount++;
            if (openingCount == WINDOW_SIZE) {
                BigDecimal low = window.stream().map(ClosedCandle::low).min(BigDecimal::compareTo).orElseThrow();
                BigDecimal high = window.stream().map(ClosedCandle::high).max(BigDecimal::compareTo).orElseThrow();
                range = new Range(low, high, low.add(high).divide(TWO));
            }
        }

        void remember(ClosedCandle candle) {
            if (window.size() == WINDOW_SIZE) {
                window.removeFirst();
            }
            window.addLast(candle);
        }

        boolean mayHaveLong() {
            return positionShares > 0 || pendingBuySequence >= 0;
        }

        Decision close(ClosedCandle candle, String reason) {
            int lots = positionShares > 0 ? Math.ceilDiv(positionShares, candle.lotSize()) : 1;
            Map<String, Object> metadata = metadata();
            metadata.put("positionEffect", "CLOSE");
            metadata.put("targetPosition", 0);
            return new Decision("SELL", BigDecimal.ONE, lots, "OK", reason, metadata);
        }

        Decision hold(String reason) {
            return new Decision("HOLD", BigDecimal.ZERO, 0, "OK", reason, metadata());
        }

        Decision degraded(String reason) {
            return new Decision("HOLD", BigDecimal.ZERO, 0, "DEGRADED", reason, metadata());
        }

        Map<String, Object> metadata() {
            var metadata = new LinkedHashMap<String, Object>();
            metadata.put("tradingDate", date.toString());
            metadata.put("openingCandles", openingCount);
            if (range != null) {
                metadata.put("rangeLow", range.low().toPlainString());
                metadata.put("rangeHigh", range.high().toPlainString());
                metadata.put("rangeMidpoint", range.midpoint().toPlainString());
            }
            return metadata;
        }
    }
}
