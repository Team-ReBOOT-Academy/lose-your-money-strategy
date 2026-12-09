package ru.kutalev.strategy.infrastructure.kafka.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record RegistrationResultPayloadDto(
        String accountId,
        String groupId,
        String strategyId,
        String serviceName,
        String status,
        String reason
) {
}
