package ru.kutalev.strategy.infrastructure.kafka.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record InstrumentDto(
        String ticker,
        String figi,
        String currency,
        Integer lotSize
) {
}
