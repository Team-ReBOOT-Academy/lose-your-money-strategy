package ru.kutalev.strategy.domain.strategy;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.InstrumentKey;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.StrategyState;
import ru.kutalev.strategy.domain.model.TradingSignal;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class BollingerBandsTradingStrategyTest {

    private static final String RUN_ID = "run-bb-test";
    private static final String TICKER = "SBER";
    private static final LocalDate TRADING_DATE = LocalDate.of(2026, 4, 3); // Friday

    private BollingerBandsTradingStrategy strategy;
    private StrategyState state;

    @BeforeEach
    void setUp() {
        strategy = new BollingerBandsTradingStrategy(new BollingerBandsSettings(
                20,
                new BigDecimal("2.0"),
                1,
                new BigDecimal("0.0005")
        ));
        state = new StrategyState(new InstrumentKey(RUN_ID, TICKER));
    }

    @Test
    void returnsHoldWithExplicitWarmupMetadataUntilWindowFilled() {
        for (int i = 1; i <= 19; i++) {
            Candle candle = candle(i, oscillatingPrice(i), TRADING_DATE, "MAIN_SESSION");
            Recommendation rec = strategy.evaluate(candle, state, DataQuality.OK, 1L);

            assertThat(rec.signal()).isEqualTo(TradingSignal.HOLD);
            assertThat(rec.confidence()).isEqualTo(0.0);
            assertThat(rec.suggestedQuantity()).isEqualTo(0);
            assertThat(rec.reason()).contains("Прогрев");
            assertThat(rec.metadata()).containsEntry("phase", "WARMUP");
            assertThat(rec.metadata()).containsEntry("warmupCurrent", i);
            assertThat(rec.metadata()).containsEntry("warmupRequired", 20);
        }
    }

    @Test
    void emitsBuyWhenCloseBreaksBelowLowerBandFromFlatPosition() {
        warmUpOscillating(19, TRADING_DATE);

        Recommendation rec = strategy.evaluate(
                candle(20, "90.00", TRADING_DATE, "MAIN_SESSION"),
                state,
                DataQuality.OK,
                2L
        );

        assertThat(rec.signal()).isEqualTo(TradingSignal.BUY);
        assertThat(rec.suggestedQuantity()).isEqualTo(1);
        assertThat(rec.confidence()).isBetween(0.1, 1.0);
        assertThat(rec.reason()).contains("BUY");
        assertThat(rec.metadata())
                .containsKeys("middleBand", "upperBand", "lowerBand", "stdDev", "zScore")
                .doesNotContainKey("positionEffect");
        assertThat((Double) rec.metadata().get("zScore")).isLessThan(-2.0);
        assertThat(state.getOpenPositionLots()).isEqualTo(1);
    }

    @Test
    void emitsSellWhenCloseBreaksAboveUpperBandFromFlatPosition() {
        warmUpOscillating(19, TRADING_DATE);

        Recommendation rec = strategy.evaluate(
                candle(20, "110.00", TRADING_DATE, "MAIN_SESSION"),
                state,
                DataQuality.OK,
                2L
        );

        assertThat(rec.signal()).isEqualTo(TradingSignal.SELL);
        assertThat(rec.suggestedQuantity()).isEqualTo(1);
        assertThat(rec.confidence()).isBetween(0.1, 1.0);
        assertThat(rec.reason()).contains("SELL");
        assertThat((Double) rec.metadata().get("zScore")).isGreaterThan(2.0);
        assertThat(state.getOpenPositionLots()).isEqualTo(-1);
    }

    @Test
    void emitsHoldWhenPriceStaysInsideBands() {
        warmUpOscillating(19, TRADING_DATE);

        Recommendation rec = strategy.evaluate(
                candle(20, "100.00", TRADING_DATE, "MAIN_SESSION"),
                state,
                DataQuality.OK,
                1L
        );

        assertThat(rec.signal()).isEqualTo(TradingSignal.HOLD);
        assertThat(rec.confidence()).isEqualTo(0.0);
        assertThat(rec.suggestedQuantity()).isEqualTo(0);
        assertThat(rec.metadata()).containsEntry("phase", "ACTIVE");
        assertThat(state.getOpenPositionLots()).isEqualTo(0);
    }

    @Test
    void closesLongWithExplicitCloseMetadataWhenPriceBreaksUpperBand() {
        warmUpOscillating(19, TRADING_DATE);
        Recommendation buy = strategy.evaluate(candle(20, "90.00", TRADING_DATE, "MAIN_SESSION"), state, DataQuality.OK, 1L);
        assertThat(buy.signal()).isEqualTo(TradingSignal.BUY);
        assertThat(state.getOpenPositionLots()).isEqualTo(1);

        Recommendation close = strategy.evaluate(candle(21, "115.00", TRADING_DATE, "MAIN_SESSION"), state, DataQuality.OK, 1L);

        assertThat(close.signal()).isEqualTo(TradingSignal.SELL);
        assertThat(close.suggestedQuantity()).isEqualTo(1);
        assertThat(close.confidence()).isBetween(0.1, 1.0);
        assertThat(close.metadata())
                .containsEntry("positionEffect", "CLOSE")
                .containsEntry("targetPosition", 0);
        assertThat(state.getOpenPositionLots()).isEqualTo(0);
    }

    @Test
    void closesShortWithExplicitCloseMetadataWhenPriceBreaksLowerBand() {
        warmUpOscillating(19, TRADING_DATE);
        Recommendation sell = strategy.evaluate(candle(20, "110.00", TRADING_DATE, "MAIN_SESSION"), state, DataQuality.OK, 1L);
        assertThat(sell.signal()).isEqualTo(TradingSignal.SELL);
        assertThat(state.getOpenPositionLots()).isEqualTo(-1);

        Recommendation close = strategy.evaluate(candle(21, "85.00", TRADING_DATE, "MAIN_SESSION"), state, DataQuality.OK, 1L);

        assertThat(close.signal()).isEqualTo(TradingSignal.BUY);
        assertThat(close.suggestedQuantity()).isEqualTo(1);
        assertThat(close.metadata())
                .containsEntry("positionEffect", "CLOSE")
                .containsEntry("targetPosition", 0);
        assertThat(state.getOpenPositionLots()).isEqualTo(0);
    }

    @Test
    void doesNotStackPositionWhenAlreadyLongAndLowerBandBreachedAgain() {
        warmUpOscillating(19, TRADING_DATE);
        strategy.evaluate(candle(20, "90.00", TRADING_DATE, "MAIN_SESSION"), state, DataQuality.OK, 1L);
        assertThat(state.getOpenPositionLots()).isEqualTo(1);

        Recommendation secondDrop = strategy.evaluate(candle(21, "80.00", TRADING_DATE, "MAIN_SESSION"), state, DataQuality.OK, 1L);

        assertThat(secondDrop.signal()).isEqualTo(TradingSignal.HOLD);
        assertThat(secondDrop.suggestedQuantity()).isEqualTo(0);
        assertThat(state.getOpenPositionLots()).isEqualTo(1);
    }

    @Test
    void blocksNewEntriesAndFlattensLongInFlattenPhase() {
        warmUpOscillating(19, TRADING_DATE);
        state.setOpenPositionLots(2);

        Recommendation flattenClose = strategy.evaluate(
                candle(20, "100.00", TRADING_DATE, "FLATTEN"),
                state,
                DataQuality.OK,
                1L
        );

        assertThat(flattenClose.signal()).isEqualTo(TradingSignal.SELL);
        assertThat(flattenClose.suggestedQuantity()).isEqualTo(2);
        assertThat(flattenClose.confidence()).isEqualTo(1.0);
        assertThat(flattenClose.metadata())
                .containsEntry("positionEffect", "CLOSE")
                .containsEntry("targetPosition", 0)
                .containsEntry("sessionPhase", "FLATTEN");
        assertThat(state.getOpenPositionLots()).isEqualTo(0);

        // Next FLATTEN candle with extreme drop MUST NOT open a new position.
        Recommendation flattenHold = strategy.evaluate(
                candle(21, "70.00", TRADING_DATE, "FLATTEN"),
                state,
                DataQuality.OK,
                1L
        );
        assertThat(flattenHold.signal()).isEqualTo(TradingSignal.HOLD);
        assertThat(flattenHold.suggestedQuantity()).isEqualTo(0);
        assertThat(state.getOpenPositionLots()).isEqualTo(0);
    }

    @Test
    void flattensShortPositionInFlattenPhase() {
        warmUpOscillating(19, TRADING_DATE);
        state.setOpenPositionLots(-3);

        Recommendation flattenClose = strategy.evaluate(
                candle(20, "100.00", TRADING_DATE, "FLATTEN"),
                state,
                DataQuality.OK,
                1L
        );

        assertThat(flattenClose.signal()).isEqualTo(TradingSignal.BUY);
        assertThat(flattenClose.suggestedQuantity()).isEqualTo(3);
        assertThat(flattenClose.confidence()).isEqualTo(1.0);
        assertThat(flattenClose.metadata())
                .containsEntry("positionEffect", "CLOSE")
                .containsEntry("targetPosition", 0);
        assertThat(state.getOpenPositionLots()).isEqualTo(0);
    }

    @Test
    void blocksNewEntriesInOutsideMainSessionAndWarmupPhases() {
        warmUpOscillating(19, TRADING_DATE);

        Recommendation outside = strategy.evaluate(
                candle(20, "80.00", TRADING_DATE, "OUTSIDE_MAIN_SESSION"),
                state,
                DataQuality.OK,
                1L
        );
        assertThat(outside.signal()).isEqualTo(TradingSignal.HOLD);
        assertThat(outside.suggestedQuantity()).isEqualTo(0);

        Recommendation warmupPhase = strategy.evaluate(
                candle(21, "80.00", TRADING_DATE, "MAIN_SESSION_WARMUP"),
                state,
                DataQuality.OK,
                1L
        );
        assertThat(warmupPhase.signal()).isEqualTo(TradingSignal.HOLD);
        assertThat(warmupPhase.metadata()).containsEntry("phase", "WARMUP");
    }

    @Test
    void resetsIndicatorWindowPerTradingDateWithoutSkippingWeekends() {
        // Fill Friday completely.
        warmUpOscillating(20, TRADING_DATE);
        assertThat(state.getRecentCandles()).hasSize(20);

        // Next day is Saturday (weekend) — must reset window for new tradingDate and NOT drop weekend candles!
        LocalDate saturday = LocalDate.of(2026, 4, 4);
        Recommendation firstSat = strategy.evaluate(candle(21, "90.00", saturday, "MAIN_SESSION"), state, DataQuality.OK, 1L);
        assertThat(firstSat.signal()).isEqualTo(TradingSignal.HOLD);
        assertThat(firstSat.metadata())
                .containsEntry("phase", "WARMUP")
                .containsEntry("warmupCurrent", 1)
                .containsEntry("tradingDate", "2026-04-04");
        assertThat(state.getRecentCandles()).hasSize(1);

        // Collect 18 more Saturday candles + 1 sharp drop on Saturday candle #20 -> MUST emit BUY on weekend!
        for (int i = 2; i <= 19; i++) {
            strategy.evaluate(candle(20 + i, oscillatingPrice(i), saturday, "MAIN_SESSION"), state, DataQuality.OK, 1L);
        }
        Recommendation satBuy = strategy.evaluate(candle(40, "82.00", saturday, "MAIN_SESSION"), state, DataQuality.OK, 1L);
        assertThat(satBuy.signal()).isEqualTo(TradingSignal.BUY);
        assertThat(satBuy.metadata()).containsEntry("tradingDate", "2026-04-04");
    }

    @Test
    void returnsHoldWhenVolatilityIsZeroFlatMarket() {
        for (int i = 1; i <= 20; i++) {
            Recommendation rec = strategy.evaluate(candle(i, "100.00", TRADING_DATE, "MAIN_SESSION"), state, DataQuality.OK, 1L);
            assertThat(rec.signal()).isEqualTo(TradingSignal.HOLD);
            assertThat(rec.confidence()).isEqualTo(0.0);
        }
    }

    @Test
    void returnsDegradedHoldWithoutCorruptingSlidingWindow() {
        warmUpOscillating(10, TRADING_DATE);
        int sizeBefore = state.getRecentCandles().size();

        Recommendation degraded = strategy.evaluate(
                candle(5, "50.00", TRADING_DATE, "MAIN_SESSION"),
                state,
                DataQuality.DEGRADED,
                1L
        );

        assertThat(degraded.signal()).isEqualTo(TradingSignal.HOLD);
        assertThat(degraded.dataQuality()).isEqualTo(DataQuality.DEGRADED);
        assertThat(state.getRecentCandles()).hasSize(sizeBefore);
    }

    @Test
    void isStrictlyReproducibleAndHasNoLookAheadBias() {
        List<Candle> series = new ArrayList<>();
        for (int i = 1; i <= 19; i++) {
            series.add(candle(i, oscillatingPrice(i), TRADING_DATE, "MAIN_SESSION"));
        }
        series.add(candle(20, "90.00", TRADING_DATE, "MAIN_SESSION"));
        series.add(candle(21, "100.00", TRADING_DATE, "MAIN_SESSION"));
        series.add(candle(22, "115.00", TRADING_DATE, "MAIN_SESSION"));
        series.add(candle(23, "100.00", TRADING_DATE, "FLATTEN"));

        List<Recommendation> runA = runSequence(series);
        List<Recommendation> runB = runSequence(series);
        List<Recommendation> prefixOnly = runSequence(series.subList(0, 20));

        assertThat(runA).hasSameSizeAs(runB);
        for (int i = 0; i < runA.size(); i++) {
            assertThat(runA.get(i).signal()).isEqualTo(runB.get(i).signal());
            assertThat(runA.get(i).confidence()).isEqualTo(runB.get(i).confidence());
            assertThat(runA.get(i).suggestedQuantity()).isEqualTo(runB.get(i).suggestedQuantity());
            assertThat(runA.get(i).metadata()).isEqualTo(runB.get(i).metadata());
        }

        // Proves zero look-ahead: decision at candle 20 is identical whether candles 21..23 exist or not.
        assertThat(prefixOnly.get(19).signal()).isEqualTo(runA.get(19).signal());
        assertThat(prefixOnly.get(19).confidence()).isEqualTo(runA.get(19).confidence());
        assertThat(prefixOnly.get(19).metadata()).isEqualTo(runA.get(19).metadata());
    }

    @Test
    void handlesLegacyCandlesWithoutTradingDateOrSessionPhase() {
        for (int i = 1; i <= 19; i++) {
            strategy.evaluate(candle(i, oscillatingPrice(i), null, null), state, DataQuality.OK, 1L);
        }
        Recommendation rec = strategy.evaluate(candle(20, "90.00", null, null), state, DataQuality.OK, 1L);

        assertThat(rec.signal()).isEqualTo(TradingSignal.BUY);
        assertThat(rec.metadata()).containsEntry("sessionPhase", "MAIN_SESSION");
    }

    private List<Recommendation> runSequence(List<Candle> candles) {
        BollingerBandsTradingStrategy freshStrategy = new BollingerBandsTradingStrategy(strategy.getSettings());
        StrategyState freshState = new StrategyState(new InstrumentKey(RUN_ID, TICKER));
        List<Recommendation> out = new ArrayList<>();
        for (Candle c : candles) {
            out.add(freshStrategy.evaluate(c, freshState, DataQuality.OK, 1L));
        }
        return out;
    }

    private void warmUpOscillating(int count, LocalDate date) {
        for (int i = 1; i <= count; i++) {
            strategy.evaluate(candle(i, oscillatingPrice(i), date, "MAIN_SESSION"), state, DataQuality.OK, 1L);
        }
    }

    private static String oscillatingPrice(int index) {
        return switch (index % 3) {
            case 0 -> "99.50";
            case 1 -> "100.00";
            default -> "100.50";
        };
    }

    private static Candle candle(long seq, String closePrice, LocalDate tradingDate, String sessionPhase) {
        BigDecimal price = new BigDecimal(closePrice);
        return new Candle(
                "ev-" + seq + "-" + (tradingDate != null ? tradingDate : "legacy"),
                "corr-" + seq,
                RUN_ID,
                TICKER,
                "",
                "RUB",
                10,
                "1m",
                seq,
                Instant.parse("2026-04-03T08:00:00Z").plusSeconds(seq * 60),
                tradingDate,
                sessionPhase,
                price,
                price.add(new BigDecimal("0.20")),
                price.subtract(new BigDecimal("0.20")),
                price,
                1000L,
                false
        );
    }
}
