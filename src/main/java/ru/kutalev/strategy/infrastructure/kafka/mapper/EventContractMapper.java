package ru.kutalev.strategy.infrastructure.kafka.mapper;

import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.infrastructure.kafka.dto.CandleClosedPayloadDto;
import ru.kutalev.strategy.infrastructure.kafka.dto.EventEnvelopeDto;
import ru.kutalev.strategy.infrastructure.kafka.dto.InstrumentDto;
import ru.kutalev.strategy.infrastructure.kafka.dto.RegistrationResultPayloadDto;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;

public class EventContractMapper {

    public static final String CANDLE_EVENT_TYPE = "market.candle.closed";
    public static final String REGISTRATION_RESULT_EVENT_TYPE = "account.registration.result";
    public static final String SUPPORTED_SCHEMA_VERSION = EventEnvelopeDto.SCHEMA_VERSION_1_0;

    private final ObjectMapper objectMapper;
    private final JavaType candleEnvelopeType;
    private final JavaType registrationResultEnvelopeType;

    public EventContractMapper(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
        this.candleEnvelopeType = objectMapper.getTypeFactory()
                                              .constructParametricType(EventEnvelopeDto.class, CandleClosedPayloadDto.class);
        this.registrationResultEnvelopeType = objectMapper.getTypeFactory()
                                                          .constructParametricType(EventEnvelopeDto.class, RegistrationResultPayloadDto.class);
    }

    public Candle parseAndValidateCandle(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            throw new InvalidEventContractException("Raw candle message is null or blank");
        }
        EventEnvelopeDto<CandleClosedPayloadDto> envelope;
        try {
            envelope = objectMapper.readValue(rawJson, candleEnvelopeType);
        } catch (JacksonException ex) {
            throw new InvalidEventContractException("Failed to deserialize candle JSON: " + ex.getOriginalMessage(), ex);
        }

        validateEnvelope(envelope, CANDLE_EVENT_TYPE);
        CandleClosedPayloadDto payload = envelope.payload();
        if (payload == null) {
            throw new InvalidEventContractException("Candle payload is missing");
        }
        requireNonBlank(payload.runId(), "payload.runId");
        requireNonBlank(payload.timeframe(), "payload.timeframe");
        if (payload.sequenceNumber() == null || payload.sequenceNumber() < 0) {
            throw new InvalidEventContractException("payload.sequenceNumber must be non-negative");
        }
        InstrumentDto instrument = payload.instrument();
        if (instrument == null) {
            throw new InvalidEventContractException("payload.instrument is missing");
        }
        requireNonBlank(instrument.ticker(), "payload.instrument.ticker");
        if (instrument.lotSize() == null || instrument.lotSize() <= 0) {
            throw new InvalidEventContractException("payload.instrument.lotSize must be positive");
        }
        Instant candleTime = parseInstant(payload.candleTime(), "payload.candleTime");
        LocalDate tradingDate = parseOptionalDate(payload.tradingDate(), "payload.tradingDate");
        BigDecimal open = parsePositiveDecimal(payload.open(), "payload.open");
        BigDecimal high = parsePositiveDecimal(payload.high(), "payload.high");
        BigDecimal low = parsePositiveDecimal(payload.low(), "payload.low");
        BigDecimal close = parsePositiveDecimal(payload.close(), "payload.close");
        if (high.compareTo(low) < 0) {
            throw new InvalidEventContractException("payload.high must be >= payload.low");
        }
        if (payload.volume() == null || payload.volume() < 0) {
            throw new InvalidEventContractException("payload.volume must be non-negative");
        }

        try {
            return new Candle(
                    envelope.eventId(),
                    envelope.correlationId(),
                    payload.runId(),
                    instrument.ticker(),
                    instrument.figi(),
                    instrument.currency(),
                    instrument.lotSize(),
                    payload.timeframe(),
                    payload.sequenceNumber(),
                    candleTime,
                    tradingDate,
                    payload.sessionPhase(),
                    open,
                    high,
                    low,
                    close,
                    payload.volume(),
                    Boolean.TRUE.equals(payload.isWarmup())
            );
        } catch (IllegalArgumentException ex) {
            throw new InvalidEventContractException("Domain invariant violation: " + ex.getMessage(), ex);
        }
    }

    public EventEnvelopeDto<RegistrationResultPayloadDto> parseRegistrationResult(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            throw new InvalidEventContractException("Raw registration result message is null or blank");
        }
        EventEnvelopeDto<RegistrationResultPayloadDto> envelope;
        try {
            envelope = objectMapper.readValue(rawJson, registrationResultEnvelopeType);
        } catch (JacksonException ex) {
            throw new InvalidEventContractException("Failed to deserialize registration result JSON", ex);
        }
        validateEnvelope(envelope, REGISTRATION_RESULT_EVENT_TYPE);
        if (envelope.payload() == null) {
            throw new InvalidEventContractException("Registration result payload is missing");
        }
        return envelope;
    }

    private void validateEnvelope(EventEnvelopeDto<?> envelope, String expectedEventType) {
        if (envelope == null) {
            throw new InvalidEventContractException("Event envelope is null");
        }
        requireNonBlank(envelope.eventId(), "eventId");
        requireNonBlank(envelope.eventType(), "eventType");
        if (!expectedEventType.equals(envelope.eventType())) {
            throw new InvalidEventContractException(
                    "Unexpected eventType: expected=" + expectedEventType + ", actual=" + envelope.eventType());
        }
        requireNonBlank(envelope.schemaVersion(), "schemaVersion");
        if (!SUPPORTED_SCHEMA_VERSION.equals(envelope.schemaVersion())) {
            throw new InvalidEventContractException(
                    "Unsupported schemaVersion: " + envelope.schemaVersion());
        }
        parseInstant(envelope.occurredAt(), "occurredAt");
        requireNonBlank(envelope.correlationId(), "correlationId");
        requireNonBlank(envelope.producer(), "producer");
    }

    private static void requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new InvalidEventContractException("Missing mandatory field: " + field);
        }
    }

    private static Instant parseInstant(String value, String field) {
        requireNonBlank(value, field);
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException ex) {
            throw new InvalidEventContractException("Invalid ISO-8601 UTC timestamp in " + field + ": " + value, ex);
        }
    }

    private static LocalDate parseOptionalDate(String value, String field) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException ex) {
            throw new InvalidEventContractException("Invalid date in " + field + ": " + value, ex);
        }
    }

    private static BigDecimal parsePositiveDecimal(String value, String field) {
        requireNonBlank(value, field);
        try {
            BigDecimal decimal = new BigDecimal(value);
            if (decimal.compareTo(BigDecimal.ZERO) <= 0) {
                throw new InvalidEventContractException(field + " must be positive: " + value);
            }
            return decimal;
        } catch (NumberFormatException ex) {
            throw new InvalidEventContractException("Invalid decimal value in " + field + ": " + value, ex);
        }
    }
}
