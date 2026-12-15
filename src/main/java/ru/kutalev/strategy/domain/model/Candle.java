package ru.kutalev.strategy.domain.model;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

public record Candle(
        String eventId,
        String correlationId,
        String runId,
        String ticker,
        String figi,
        String currency,
        int lotSize,
        String timeframe,
        long sequenceNumber,
        Instant candleTime,
        LocalDate tradingDate,
        String sessionPhase,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume,
        boolean warmup
) {
    public Candle {
        requireNonBlank(eventId, "eventId");
        requireNonBlank(correlationId, "correlationId");
        requireNonBlank(runId, "runId");
        requireNonBlank(ticker, "ticker");
        requireNonBlank(timeframe, "timeframe");
        Objects.requireNonNull(candleTime, "candleTime must not be null");
        requirePositive(open, "open");
        requirePositive(high, "high");
        requirePositive(low, "low");
        requirePositive(close, "close");

        if (lotSize <= 0) {
            throw new IllegalArgumentException("lotSize must be positive");
        }
        if (sequenceNumber < 0) {
            throw new IllegalArgumentException("sequenceNumber must not be negative");
        }
        if (high.compareTo(low) < 0) {
            throw new IllegalArgumentException("high price must be >= low price");
        }
        if (volume < 0) {
            throw new IllegalArgumentException("volume must not be negative");
        }
        figi = figi == null ? "" : figi;
        currency = (currency == null || currency.isBlank()) ? "RUB" : currency;
    }

    public InstrumentKey instrumentKey() {
        return new InstrumentKey(runId, ticker);
    }

    private static void requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }

    private static void requirePositive(BigDecimal value, String field) {
        if (value == null || value.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException(field + " must be positive");
        }
    }
}
