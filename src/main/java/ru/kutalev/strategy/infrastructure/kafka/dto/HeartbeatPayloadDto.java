package ru.kutalev.strategy.infrastructure.kafka.dto;

import java.util.Map;

public record HeartbeatPayloadDto(
        String secretKey,
        String accountId,
        String groupId,
        String strategyId,
        String serviceName,
        String instanceId,
        String status,
        String startedAt,
        String sentAt,
        long processedCandles,
        long publishedRecommendations,
        Long lastProcessedSequenceNumber,
        Map<String, Object> metadata
) {
}
