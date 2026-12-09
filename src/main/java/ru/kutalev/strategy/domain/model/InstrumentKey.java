package ru.kutalev.strategy.domain.model;

public record InstrumentKey(
        String runId,
        String ticker
) {
    public InstrumentKey {
        if (runId == null || runId.isBlank()) {
            throw new IllegalArgumentException("runId must not be blank");
        }
        if (ticker == null || ticker.isBlank()) {
            throw new IllegalArgumentException("ticker must not be blank");
        }
    }
}
