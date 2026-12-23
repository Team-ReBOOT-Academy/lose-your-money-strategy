package ru.kutalev.strategy.domain.strategy;

import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.CandleSnapshot;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.SessionPhase;
import ru.kutalev.strategy.domain.model.StrategyState;
import ru.kutalev.strategy.domain.model.TradingSignal;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Symmetric intraday Bollinger Bands trading strategy (pure Java 21, BigDecimal).
 * Uses only the current and previous N-1 candles of the active tradingDate (no look-ahead),
 * respects sessionPhase (blocks new entries in FLATTEN/OUTSIDE_MAIN_SESSION/MAIN_SESSION_WARMUP),
 * and emits explicit CLOSE signals (positionEffect=CLOSE, targetPosition=0) to avoid overnight carry.
 */
public class BollingerBandsTradingStrategy implements TradingStrategy {

    public static final String STRATEGY_NAME = "bollinger-bands";
    private static final ZoneId MOSCOW_ZONE = ZoneId.of("Europe/Moscow");
    private static final MathContext MC = MathContext.DECIMAL64;
    private static final int DISPLAY_SCALE = 6;

    private final BollingerBandsSettings settings;

    public BollingerBandsTradingStrategy() {
        this(BollingerBandsSettings.defaults());
    }

    public BollingerBandsTradingStrategy(BollingerBandsSettings settings) {
        this.settings = Objects.requireNonNull(settings, "settings must not be null");
    }

    public BollingerBandsSettings getSettings() {
        return settings;
    }

    @Override
    public Recommendation evaluate(
            Candle candle,
            StrategyState state,
            DataQuality dataQuality,
            long processingTimeMs
    ) {
        Objects.requireNonNull(candle, "candle must not be null");
        Objects.requireNonNull(state, "state must not be null");
        Objects.requireNonNull(dataQuality, "dataQuality must not be null");

        LocalDate effectiveDate = resolveTradingDate(candle);
        SessionPhase phase = SessionPhase.fromRaw(candle.sessionPhase());
        long safeProcessingMs = Math.max(0L, processingTimeMs);

        if (dataQuality == DataQuality.DEGRADED) {
            Map<String, Object> meta = baseMetadata(effectiveDate, phase, state);
            meta.put("phase", "DEGRADED_ORDER");
            return buildRecommendation(
                    candle,
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    DataQuality.DEGRADED,
                    "Нарушен порядок свечей (DEGRADED): безопасный сигнал HOLD, окно индикаторов не изменено",
                    safeProcessingMs,
                    meta
            );
        }

        // Accumulate candle into tradingDate-scoped sliding window (weekend candles are preserved).
        CandleSnapshot snapshot = CandleSnapshot.fromCandle(candle, effectiveDate);
        state.recordCandleForDate(snapshot, settings.windowSize(), candle.lotSize());
        List<CandleSnapshot> window = state.getRecentCandles();
        int openPosition = state.getOpenPositionLots();

        // 1. Mandatory intraday flatten / outside main session rules (no overnight positions, no new entries).
        if (phase.requiresFlatten()) {
            if (openPosition != 0) {
                return buildCloseRecommendation(
                        candle,
                        state,
                        effectiveDate,
                        phase,
                        openPosition,
                        1.0,
                        "Закрытие внутридневной позиции в фазе " + phase.name() + " (перенос на следующий день запрещён)",
                        safeProcessingMs,
                        null
                );
            }
            Map<String, Object> meta = baseMetadata(effectiveDate, phase, state);
            meta.put("phase", phase.name());
            return buildRecommendation(
                    candle,
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    dataQuality,
                    "Фаза " + phase.name() + ": открытой позиции нет, новые входы запрещены",
                    safeProcessingMs,
                    meta
            );
        }

        // 2. Session warmup or insufficient indicator window -> HOLD with explicit warmup metadata.
        if (phase == SessionPhase.MAIN_SESSION_WARMUP || window.size() < settings.windowSize()) {
            Map<String, Object> meta = baseMetadata(effectiveDate, phase, state);
            meta.put("phase", "WARMUP");
            meta.put("warmupCurrent", window.size());
            meta.put("warmupRequired", settings.windowSize());
            String reason = phase == SessionPhase.MAIN_SESSION_WARMUP
                    ? String.format("Прогрев сессии (MAIN_SESSION_WARMUP): накоплено %d/%d свечей за %s",
                            window.size(), settings.windowSize(), effectiveDate)
                    : String.format("Прогрев Bollinger Bands: накоплено %d/%d свечей за %s",
                            window.size(), settings.windowSize(), effectiveDate);
            return buildRecommendation(
                    candle,
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    dataQuality,
                    reason,
                    safeProcessingMs,
                    meta
            );
        }

        // 3. Compute Bollinger Bands strictly from current and previous N-1 candles.
        Bands bands = computeBands(window, settings.stdDevMultiplier());
        BigDecimal close = candle.close();

        Map<String, Object> bandMeta = baseMetadata(effectiveDate, phase, state);
        bandMeta.put("phase", "ACTIVE");
        bandMeta.put("close", close.setScale(DISPLAY_SCALE, RoundingMode.HALF_UP).doubleValue());
        bandMeta.put("middleBand", bands.middle().setScale(DISPLAY_SCALE, RoundingMode.HALF_UP).doubleValue());
        bandMeta.put("upperBand", bands.upper().setScale(DISPLAY_SCALE, RoundingMode.HALF_UP).doubleValue());
        bandMeta.put("lowerBand", bands.lower().setScale(DISPLAY_SCALE, RoundingMode.HALF_UP).doubleValue());
        bandMeta.put("stdDev", bands.stdDev().setScale(DISPLAY_SCALE, RoundingMode.HALF_UP).doubleValue());
        bandMeta.put("bandwidth", bands.bandwidth().setScale(DISPLAY_SCALE, RoundingMode.HALF_UP).doubleValue());

        if (bands.stdDev().compareTo(BigDecimal.ZERO) <= 0
                || bands.bandwidth().compareTo(settings.minBandwidthRatio()) < 0) {
            bandMeta.put("zScore", 0.0);
            return buildRecommendation(
                    candle,
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    dataQuality,
                    String.format("Низкая волатильность (stdDev=%s, bandwidth=%s): сигнал HOLD",
                            formatDecimal(bands.stdDev()), formatDecimal(bands.bandwidth())),
                    safeProcessingMs,
                    bandMeta
            );
        }

        BigDecimal zScore = close.subtract(bands.middle(), MC).divide(bands.stdDev(), MC);
        bandMeta.put("zScore", zScore.setScale(4, RoundingMode.HALF_UP).doubleValue());

        // 4. Lower band breach -> BUY (close short or open long).
        if (close.compareTo(bands.lower()) < 0) {
            double confidence = computeConfidence(zScore.abs(), settings.stdDevMultiplier());
            if (openPosition < 0) {
                return buildCloseRecommendation(
                        candle,
                        state,
                        effectiveDate,
                        phase,
                        openPosition,
                        confidence,
                        String.format("Цена %s ниже нижней полосы Боллинджера %s (z=%s): закрытие короткой позиции",
                                formatDecimal(close), formatDecimal(bands.lower()), formatDecimal(zScore)),
                        safeProcessingMs,
                        bandMeta
                );
            }
            if (openPosition == 0) {
                int qty = settings.orderQuantityLots();
                state.applyOptimisticSignal(TradingSignal.BUY, qty, false);
                bandMeta.put("openPositionLotsAfter", state.getOpenPositionLots());
                return buildRecommendation(
                        candle,
                        TradingSignal.BUY,
                        confidence,
                        qty,
                        dataQuality,
                        String.format("Цена %s ниже нижней полосы Боллинджера %s (SMA=%s, z=%s): вход в лонг BUY",
                                formatDecimal(close), formatDecimal(bands.lower()),
                                formatDecimal(bands.middle()), formatDecimal(zScore)),
                        safeProcessingMs,
                        bandMeta
                );
            }
            return buildRecommendation(
                    candle,
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    dataQuality,
                    String.format("Цена %s ниже нижней полосы %s, но длинная позиция (%d лот) уже открыта: HOLD",
                            formatDecimal(close), formatDecimal(bands.lower()), openPosition),
                    safeProcessingMs,
                    bandMeta
            );
        }

        // 5. Upper band breach -> SELL (close long or open short).
        if (close.compareTo(bands.upper()) > 0) {
            double confidence = computeConfidence(zScore.abs(), settings.stdDevMultiplier());
            if (openPosition > 0) {
                return buildCloseRecommendation(
                        candle,
                        state,
                        effectiveDate,
                        phase,
                        openPosition,
                        confidence,
                        String.format("Цена %s выше верхней полосы Боллинджера %s (z=%s): закрытие длинной позиции",
                                formatDecimal(close), formatDecimal(bands.upper()), formatDecimal(zScore)),
                        safeProcessingMs,
                        bandMeta
                );
            }
            if (openPosition == 0) {
                int qty = settings.orderQuantityLots();
                state.applyOptimisticSignal(TradingSignal.SELL, qty, false);
                bandMeta.put("openPositionLotsAfter", state.getOpenPositionLots());
                return buildRecommendation(
                        candle,
                        TradingSignal.SELL,
                        confidence,
                        qty,
                        dataQuality,
                        String.format("Цена %s выше верхней полосы Боллинджера %s (SMA=%s, z=%s): вход в шорт SELL",
                                formatDecimal(close), formatDecimal(bands.upper()),
                                formatDecimal(bands.middle()), formatDecimal(zScore)),
                        safeProcessingMs,
                        bandMeta
                );
            }
            return buildRecommendation(
                    candle,
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    dataQuality,
                    String.format("Цена %s выше верхней полосы %s, но короткая позиция (%d лот) уже открыта: HOLD",
                            formatDecimal(close), formatDecimal(bands.upper()), openPosition),
                    safeProcessingMs,
                    bandMeta
            );
        }

        // 6. Inside bands -> HOLD.
        return buildRecommendation(
                candle,
                TradingSignal.HOLD,
                0.0,
                0,
                dataQuality,
                String.format("Цена %s внутри полос Боллинджера [%s; %s] (SMA=%s): HOLD",
                        formatDecimal(close), formatDecimal(bands.lower()),
                        formatDecimal(bands.upper()), formatDecimal(bands.middle())),
                safeProcessingMs,
                bandMeta
        );
    }

    private Recommendation buildCloseRecommendation(
            Candle candle,
            StrategyState state,
            LocalDate effectiveDate,
            SessionPhase phase,
            int openPosition,
            double confidence,
            String reason,
            long processingTimeMs,
            Map<String, Object> existingMeta
    ) {
        TradingSignal closeSignal = openPosition > 0 ? TradingSignal.SELL : TradingSignal.BUY;
        int closeQuantity = Math.abs(openPosition);
        state.applyOptimisticSignal(closeSignal, closeQuantity, true);

        Map<String, Object> meta = existingMeta != null
                ? new LinkedHashMap<>(existingMeta)
                : baseMetadata(effectiveDate, phase, state);
        meta.put("positionEffect", "CLOSE");
        meta.put("targetPosition", 0);
        meta.put("closedPositionLots", openPosition);
        meta.put("openPositionLotsAfter", state.getOpenPositionLots());

        return buildRecommendation(
                candle,
                closeSignal,
                clampConfidence(confidence),
                closeQuantity,
                DataQuality.OK,
                reason,
                processingTimeMs,
                meta
        );
    }

    private Map<String, Object> baseMetadata(LocalDate effectiveDate, SessionPhase phase, StrategyState state) {
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("strategy", STRATEGY_NAME);
        meta.put("windowSize", settings.windowSize());
        meta.put("stdDevMultiplier", settings.stdDevMultiplier().doubleValue());
        meta.put("tradingDate", effectiveDate.toString());
        meta.put("sessionPhase", phase.name());
        meta.put("openPositionLots", state.getOpenPositionLots());
        return meta;
    }

    private static Bands computeBands(List<CandleSnapshot> window, BigDecimal multiplier) {
        BigDecimal count = BigDecimal.valueOf(window.size());
        BigDecimal sum = BigDecimal.ZERO;
        for (CandleSnapshot c : window) {
            sum = sum.add(c.close(), MC);
        }
        BigDecimal middle = sum.divide(count, MC);

        BigDecimal varianceSum = BigDecimal.ZERO;
        for (CandleSnapshot c : window) {
            BigDecimal diff = c.close().subtract(middle, MC);
            varianceSum = varianceSum.add(diff.multiply(diff, MC), MC);
        }
        BigDecimal variance = varianceSum.divide(count, MC);
        BigDecimal stdDev = variance.compareTo(BigDecimal.ZERO) > 0 ? variance.sqrt(MC) : BigDecimal.ZERO;
        BigDecimal offset = stdDev.multiply(multiplier, MC);
        BigDecimal upper = middle.add(offset, MC);
        BigDecimal lower = middle.subtract(offset, MC);
        BigDecimal bandwidth = middle.compareTo(BigDecimal.ZERO) > 0
                ? upper.subtract(lower, MC).divide(middle, MC)
                : BigDecimal.ZERO;
        return new Bands(middle, upper, lower, stdDev, bandwidth);
    }

    private static double computeConfidence(BigDecimal absZScore, BigDecimal multiplier) {
        BigDecimal excess = absZScore.subtract(multiplier, MC).divide(multiplier, MC);
        double raw = 0.5 + 0.5 * Math.max(0.0, excess.doubleValue());
        return clampConfidence(raw);
    }

    private static double clampConfidence(double value) {
        double clamped = Math.max(0.1, Math.min(1.0, value));
        return Math.round(clamped * 10_000.0) / 10_000.0;
    }

    private static LocalDate resolveTradingDate(Candle candle) {
        if (candle.tradingDate() != null) {
            return candle.tradingDate();
        }
        return candle.candleTime().atZone(MOSCOW_ZONE).toLocalDate();
    }

    private static String formatDecimal(BigDecimal value) {
        return value.setScale(4, RoundingMode.HALF_UP).stripTrailingZeros().toPlainString();
    }

    private static Recommendation buildRecommendation(
            Candle candle,
            TradingSignal signal,
            double confidence,
            int suggestedQuantity,
            DataQuality dataQuality,
            String reason,
            long processingTimeMs,
            Map<String, Object> metadata
    ) {
        return new Recommendation(
                UUID.randomUUID().toString(),
                candle.eventId(),
                candle.correlationId(),
                candle.eventId(),
                candle.runId(),
                candle.ticker(),
                candle.sequenceNumber(),
                signal,
                confidence,
                suggestedQuantity,
                dataQuality,
                reason,
                processingTimeMs,
                metadata
        );
    }

    private record Bands(
            BigDecimal middle,
            BigDecimal upper,
            BigDecimal lower,
            BigDecimal stdDev,
            BigDecimal bandwidth
    ) {
    }
}
