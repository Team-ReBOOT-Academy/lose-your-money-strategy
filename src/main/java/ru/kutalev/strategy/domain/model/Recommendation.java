package ru.kutalev.strategy.domain.model;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

public record Recommendation(
        String recommendationId,
        String sourceEventId,
        String correlationId,
        String causationId,
        String runId,
        String ticker,
        long sequenceNumber,
        TradingSignal signal,
        double confidence,
        int suggestedQuantity,
        DataQuality dataQuality,
        String reason,
        long processingTimeMs,
        Map<String, Object> metadata
) {
    public Recommendation {
        requireNonBlank(recommendationId, "recommendationId");
        requireNonBlank(sourceEventId, "sourceEventId");
        requireNonBlank(correlationId, "correlationId");
        requireNonBlank(causationId, "causationId");
        requireNonBlank(runId, "runId");
        requireNonBlank(ticker, "ticker");
        Objects.requireNonNull(signal, "signal must not be null");
        Objects.requireNonNull(dataQuality, "dataQuality must not be null");
        requireNonBlank(reason, "reason");

        if (sequenceNumber < 0) {
            throw new IllegalArgumentException("sequenceNumber must not be negative");
        }
        if (Double.isNaN(confidence) || confidence < 0.0 || confidence > 1.0) {
            throw new IllegalArgumentException("confidence must be between 0.0 and 1.0");
        }
        if (signal == TradingSignal.HOLD && suggestedQuantity != 0) {
            throw new IllegalArgumentException("suggestedQuantity must be 0 for HOLD signal");
        }
        if (signal != TradingSignal.HOLD && suggestedQuantity <= 0) {
            throw new IllegalArgumentException("suggestedQuantity must be > 0 for BUY/SELL signal");
        }
        if (processingTimeMs < 0) {
            throw new IllegalArgumentException("processingTimeMs must not be negative");
        }
        metadata = metadata == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
    }

    private static void requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }
}
