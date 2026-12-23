package ru.kutalev.strategy.domain.model;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

public record CandleSnapshot(
        long sequenceNumber,
        Instant candleTime,
        LocalDate tradingDate,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume
) {
    public CandleSnapshot {
        Objects.requireNonNull(candleTime, "candleTime must not be null");
        Objects.requireNonNull(tradingDate, "tradingDate must not be null");
        Objects.requireNonNull(open, "open must not be null");
        Objects.requireNonNull(high, "high must not be null");
        Objects.requireNonNull(low, "low must not be null");
        Objects.requireNonNull(close, "close must not be null");
    }

    public static CandleSnapshot fromCandle(Candle candle, LocalDate effectiveTradingDate) {
        Objects.requireNonNull(candle, "candle must not be null");
        return new CandleSnapshot(
                candle.sequenceNumber(),
                candle.candleTime(),
                effectiveTradingDate,
                candle.open(),
                candle.high(),
                candle.low(),
                candle.close(),
                candle.volume()
        );
    }
}
