package it.cashdle;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class OpeningRangeReclaimTest {
    private static final LocalDate DATE = LocalDate.of(2026, 12, 12); // Saturday can have a session.
    private static final String WARMUP = "MAIN_SESSION_WARMUP";
    private static final String MAIN = "MAIN_SESSION";
    private static final String FLATTEN = "FLATTEN";
    private static final String OUTSIDE = "OUTSIDE_MAIN_SESSION";

    @Test
    void holdsDuringFifteenCandlesAndBuysOnSixteenthAfterReclaim() {
        var strategy = new OpeningRangeReclaim();
        for (int minute = 0; minute < 15; minute++) {
            var decision = strategy.onCandle(candle(minute, minute, WARMUP, 100, 110, 102));
            assertEquals("HOLD", decision.signal());
            assertEquals(BigDecimal.ZERO, decision.confidence());
            assertEquals(0, decision.quantity());
            assertEquals(minute + 1, decision.metadata().get("openingCandles"));
        }
        var buy = strategy.onCandle(candle(15, 15, MAIN, 99, 104, 101));
        assertEquals("BUY", buy.signal());
        assertEquals(1, buy.quantity());
        assertEquals("100", buy.metadata().get("rangeLow"));
        assertEquals("105", buy.metadata().get("rangeMidpoint"));
        assertTrue(buy.confidence().compareTo(BigDecimal.ONE) <= 0);
    }

    @Test
    void holdsWithoutBreakAndWhenCloseDoesNotReclaimLowerHalf() {
        var strategy = ready();
        assertEquals("HOLD", strategy.onCandle(candle(15, 15, MAIN, 100, 104, 101)).signal());
        assertEquals("HOLD", strategy.onCandle(candle(16, 16, MAIN, 98, 102, 99)).signal());
        assertEquals("HOLD", strategy.onCandle(candle(17, 17, MAIN, 98, 106, 105)).signal());
    }

    @Test
    void targetAndStopBothSellOneLotWithCloseEffect() {
        var target = entered();
        assertClose(target.onCandle(candle(16, 16, MAIN, 100, 107, 105)));
        var stop = entered();
        assertClose(stop.onCandle(candle(16, 16, MAIN, 99, 103, 100)));
    }

    @Test
    void holdsAnOpenPositionBetweenTheBoundariesAndNeverEntersAgainThatDay() {
        var strategy = entered();
        assertEquals("HOLD", strategy.onCandle(candle(16, 16, MAIN, 101, 104, 102)).signal());
        assertClose(strategy.onCandle(candle(17, 17, MAIN, 102, 107, 106)));
        strategy.onPortfolioResult("run", "SBER", 17, 0);
        assertEquals("HOLD", strategy.onCandle(candle(18, 18, MAIN, 99, 105, 101)).signal());
    }

    @Test
    void flattenClosesAndNewDayStartsFreshAfterConfirmedClose() {
        var strategy = entered();
        assertClose(strategy.onCandle(candle(16, 500, FLATTEN, 101, 104, 102)));
        strategy.onPortfolioResult("run", "SBER", 16, 0);
        var nextDay = strategy.onCandle(candle("run", "SBER", DATE.plusDays(1), 17, 0,
                WARMUP, 80, 90, 83));
        assertEquals("HOLD", nextDay.signal());
        assertEquals(1, nextDay.metadata().get("openingCandles"));
        assertFalse(nextDay.metadata().containsKey("rangeLow"));
    }

    @Test
    void withoutFlattenClosesResidualPositionOnFirstCandleNextDay() {
        var strategy = entered();
        assertClose(strategy.onCandle(candle("run", "SBER", DATE.plusDays(1),
                16, 0, WARMUP, 80, 90, 83)));
    }

    @Test
    void cannotEnterOutsideMainSessionAndUsesCloseEvenWhileBuyResultIsPending() {
        var flat = ready();
        assertEquals("HOLD", flat.onCandle(candle(15, 15, WARMUP, 99, 104, 101)).signal());
        assertEquals("HOLD", flat.onCandle(candle(16, 16, OUTSIDE, 99, 104, 101)).signal());
        assertEquals("HOLD", flat.onCandle(candle(17, 17, FLATTEN, 99, 104, 101)).signal());
        var pending = ready();
        assertEquals("BUY", pending.onCandle(candle(15, 15, MAIN, 99, 104, 101)).signal());
        assertClose(pending.onCandle(candle(16, 16, FLATTEN, 101, 104, 102)));
    }

    @Test
    void keepsStateSeparateForDifferentTickersRunsAndTradingDates() {
        var strategy = ready();
        assertEquals("HOLD", strategy.onCandle(candle("run", "MOEX", DATE, 15, 15,
                WARMUP, 99, 104, 101)).signal());
        assertEquals("HOLD", strategy.onCandle(candle("other-run", "SBER", DATE, 15, 15,
                WARMUP, 99, 104, 101)).signal());
        assertEquals("BUY", strategy.onCandle(candle(15, 15, MAIN, 99, 104, 101)).signal());
        assertEquals(1, strategy.onCandle(candle("run", "MOEX", DATE.plusDays(1), 16, 0,
                WARMUP, 79, 84, 81)).metadata().get("openingCandles"));
    }

    @Test
    void ignoresOutOfOrderCandlesAndFutureOrStalePortfolioSnapshots() {
        var strategy = entered();
        strategy.onPortfolioResult("run", "SBER", 99, 0);
        strategy.onPortfolioResult("run", "SBER", 14, 0);
        assertEquals("DEGRADED", strategy.onCandle(candle(14, 14, MAIN, 60, 120, 61)).dataQuality());
        assertEquals("DEGRADED", strategy.onCandle(candle(16, 14, MAIN, 60, 120, 61)).dataQuality());
        assertClose(strategy.onCandle(candle(17, 16, FLATTEN, 101, 104, 102)));
    }

    @Test
    void missingPhaseLateStartupAndBrokenOpeningWindowDoNotAllowAnEntry() {
        var late = new OpeningRangeReclaim();
        assertEquals("DEGRADED", late.onCandle(candle(15, 15, MAIN, 98, 104, 101)).dataQuality());
        var gap = new OpeningRangeReclaim();
        gap.onCandle(candle(0, 0, WARMUP, 100, 110, 102));
        assertEquals("DEGRADED", gap.onCandle(candle(2, 2, WARMUP, 100, 110, 102)).dataQuality());
        assertEquals("HOLD", gap.onCandle(candle(15, 15, MAIN, 99, 104, 101)).signal());
        assertEquals("DEGRADED", ready().onCandle(candle(15, 15, null, 99, 104, 101)).dataQuality());
    }

    @Test
    void reproducesDecisionsOnTheSameInputPrefixAndKeepsOpeningRangeFixed() {
        var first = ready();
        var second = ready();
        List<ClosedCandle> candles = new ArrayList<>();
        for (int minute = 15; minute < 32; minute++) {
            candles.add(candle(minute, minute, MAIN, 101, 125, 108));
        }
        candles.add(candle(32, 32, MAIN, 99, 104, 101));
        assertEquals(candles.stream().map(first::onCandle).toList(),
                candles.stream().map(second::onCandle).toList());
        assertEquals("110", first.onCandle(candle(33, 33, MAIN, 101, 104, 102)).metadata().get("rangeHigh"));
    }

    private static OpeningRangeReclaim ready() {
        var strategy = new OpeningRangeReclaim();
        for (int minute = 0; minute < 15; minute++) {
            strategy.onCandle(candle(minute, minute, WARMUP, 100, 110, 102));
        }
        return strategy;
    }

    private static OpeningRangeReclaim entered() {
        var strategy = ready();
        assertEquals("BUY", strategy.onCandle(candle(15, 15, MAIN, 99, 104, 101)).signal());
        strategy.onPortfolioResult("run", "SBER", 15, 10);
        return strategy;
    }

    private static void assertClose(OpeningRangeReclaim.Decision decision) {
        assertEquals("SELL", decision.signal());
        assertEquals(1, decision.quantity());
        assertEquals("CLOSE", decision.metadata().get("positionEffect"));
        assertEquals(0, decision.metadata().get("targetPosition"));
    }

    private static ClosedCandle candle(long sequence, int minute, String phase, int low, int high, int close) {
        return candle("run", "SBER", DATE, sequence, minute, phase, low, high, close);
    }

    private static ClosedCandle candle(String run, String ticker, LocalDate date, long sequence, int minute,
                                       String phase, int low, int high, int close) {
        Instant time = Instant.parse(date + "T07:00:00Z").plus(minute, ChronoUnit.MINUTES);
        return new ClosedCandle("event-" + sequence, "chain-" + sequence, run, ticker, sequence,
                time, date, phase, "1m", 10, BigDecimal.valueOf(high), BigDecimal.valueOf(low),
                BigDecimal.valueOf(close));
    }
}
