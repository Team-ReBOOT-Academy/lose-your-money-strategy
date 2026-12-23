package ru.kutalev.strategy.infrastructure.kafka.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record RecommendationResultPayloadDto(
        String recommendationId,
        String decisionId,
        String sourceEventId,
        String runId,
        String strategyId,
        String accountId,
        String portfolioId,
        String groupId,
        String instrument,
        Long sequenceNumber,
        String recommendationStatus,
        String statusReason,
        String accountSignal,
        AccountExecutionDto accountExecution,
        AccountPortfolioDto accountPortfolio
) {
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AccountExecutionDto(
            String executionId,
            String side,
            Integer quantity,
            String price,
            String commission,
            String status,
            String reason
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AccountPortfolioDto(
            String cash,
            Integer positionQuantity,
            String averagePrice,
            String totalValue,
            String realizedPnl,
            String unrealizedPnl
    ) {
    }
}
