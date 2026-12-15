package ru.kutalev.strategy.infrastructure.kafka.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record CandleClosedPayloadDto(
        String runId,
        String groupId,
        InstrumentDto instrument,
        String timeframe,
        Long sequenceNumber,
        String candleTime,
        String tradingDate,
        String sessionPhase,
        String open,
        String high,
        String low,
        String close,
        Long volume,
        Boolean isWarmup
) {
}
