package ru.kutalev.strategy.infrastructure.kafka.dto;

public record RegistrationRequestPayloadDto(
        String secretKey,
        String accountId,
        String accountName,
        String groupId,
        String strategyId,
        String strategyName,
        String serviceName,
        String description
) {
}
