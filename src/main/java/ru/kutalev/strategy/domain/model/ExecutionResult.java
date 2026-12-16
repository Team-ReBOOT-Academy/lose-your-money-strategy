package ru.kutalev.strategy.domain.model;

import java.util.Objects;

public record ExecutionResult(
        String eventId,
        String executionId,
        String recommendationId,
        String runId,
        String accountId,
        String strategyId,
        String ticker,
        long sequenceNumber,
        String executionStatus,
        Integer portfolioPositionShares
) {
    public ExecutionResult {
        requireNonBlank(eventId, "eventId");
        requireNonBlank(runId, "runId");
        requireNonBlank(accountId, "accountId");
        requireNonBlank(strategyId, "strategyId");
        requireNonBlank(ticker, "ticker");
        if (sequenceNumber < 0) {
            throw new IllegalArgumentException("sequenceNumber must not be negative");
        }
        executionId = (executionId == null || executionId.isBlank()) ? eventId : executionId;
        recommendationId = recommendationId == null ? "" : recommendationId;
        executionStatus = executionStatus == null ? "" : executionStatus;
    }

    public InstrumentKey instrumentKey() {
        return new InstrumentKey(runId, ticker);
    }

    public boolean hasPortfolioPosition() {
        return portfolioPositionShares != null;
    }

    private static void requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }
}
