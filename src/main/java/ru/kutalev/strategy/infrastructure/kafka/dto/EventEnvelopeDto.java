package ru.kutalev.strategy.infrastructure.kafka.dto;

public record EventEnvelopeDto<T>(
        String eventId,
        String eventType,
        String schemaVersion,
        String occurredAt,
        String correlationId,
        String causationId,
        String producer,
        T payload
) {
    public static final String SCHEMA_VERSION_1_0 = "1.0";
}
