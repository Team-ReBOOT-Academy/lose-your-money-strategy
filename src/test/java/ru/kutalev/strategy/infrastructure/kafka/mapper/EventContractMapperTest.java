package ru.kutalev.strategy.infrastructure.kafka.mapper;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.kutalev.strategy.domain.model.Candle;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class EventContractMapperTest {

    private EventContractMapper mapper;

    @BeforeEach
    void setUp() {
        mapper = new EventContractMapper(JsonMapper.builder().build());
    }

    @Test
    void parsesValidSampleCandleFixture() throws IOException {
        String sampleJson = loadFixture("/fixtures/candle-closed-sample.json");

        Candle candle = mapper.parseAndValidateCandle(sampleJson);

        assertEquals("candle-sample-51", candle.eventId());
        assertEquals("run-example-SBER-000051", candle.correlationId());
        assertEquals("run-example", candle.runId());
        assertEquals("SBER", candle.ticker());
        assertEquals(10, candle.lotSize());
        assertEquals("1m", candle.timeframe());
        assertEquals(51L, candle.sequenceNumber());
        assertEquals(Instant.parse("2026-04-01T08:00:00Z"), candle.candleTime());
        assertEquals(LocalDate.parse("2026-04-01"), candle.tradingDate());
        assertEquals("MAIN_SESSION", candle.sessionPhase());
        assertEquals(new BigDecimal("281.10"), candle.open());
        assertEquals(new BigDecimal("281.80"), candle.high());
        assertEquals(new BigDecimal("280.90"), candle.low());
        assertEquals(new BigDecimal("281.40"), candle.close());
        assertEquals(150000L, candle.volume());
        assertFalse(candle.warmup());
    }

    @Test
    void rejectsMalformedJson() {
        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle("{broken json"));
    }

    @Test
    void rejectsUnsupportedSchemaVersion() throws IOException {
        String invalid = loadFixture("/fixtures/candle-closed-sample.json")
                .replace("\"schemaVersion\": \"1.0\"", "\"schemaVersion\": \"2.0\"");

        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(invalid));
    }

    @Test
    void rejectsMissingTicker() throws IOException {
        String invalid = loadFixture("/fixtures/candle-closed-sample.json")
                .replace("\"ticker\": \"SBER\"", "\"ticker\": \"\"");

        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(invalid));
    }

    @Test
    void rejectsHighLowerThanLow() throws IOException {
        String invalid = loadFixture("/fixtures/candle-closed-sample.json")
                .replace("\"high\": \"281.80\"", "\"high\": \"280.00\"");

        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(invalid));
    }

    private String loadFixture(String path) throws IOException {
        try (InputStream in = getClass().getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("Fixture not found: " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
