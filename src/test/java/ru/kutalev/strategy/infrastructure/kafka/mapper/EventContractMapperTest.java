package ru.kutalev.strategy.infrastructure.kafka.mapper;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.ExecutionResult;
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
    void rejectsUnexpectedEventType() throws IOException {
        String invalid = loadFixture("/fixtures/candle-closed-sample.json")
                .replace("\"eventType\": \"market.candle.closed\"", "\"eventType\": \"account.service.heartbeat\"");

        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(invalid));
    }

    @Test
    void rejectsBlankMandatoryEnvelopeAndPayloadFields() throws IOException {
        String base = loadFixture("/fixtures/candle-closed-sample.json");

        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(base.replace("\"eventId\": \"candle-sample-51\"", "\"eventId\": \"\"")));
        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(base.replace("\"correlationId\": \"run-example-SBER-000051\"", "\"correlationId\": \"\"")));
        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(base.replace("\"runId\": \"run-example\"", "\"runId\": \"\"")));
        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(base.replace("\"candleTime\": \"2026-04-01T08:00:00Z\"", "\"candleTime\": \"\"")));
    }

    @Test
    void rejectsMissingTicker() throws IOException {
        String invalid = loadFixture("/fixtures/candle-closed-sample.json")
                .replace("\"ticker\": \"SBER\"", "\"ticker\": \"\"");

        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(invalid));
    }

    @Test
    void rejectsNegativeSequenceVolumeOrNonPositiveLotSizeAndClose() throws IOException {
        String base = loadFixture("/fixtures/candle-closed-sample.json");

        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(base.replace("\"sequenceNumber\": 51", "\"sequenceNumber\": -1")));
        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(base.replace("\"volume\": 150000", "\"volume\": -10")));
        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(base.replace("\"lotSize\": 10", "\"lotSize\": 0")));
        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(base.replace("\"close\": \"281.40\"", "\"close\": \"0\"")));
    }

    @Test
    void rejectsHighLowerThanLow() throws IOException {
        String invalid = loadFixture("/fixtures/candle-closed-sample.json")
                .replace("\"high\": \"281.80\"", "\"high\": \"280.00\"");

        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseAndValidateCandle(invalid));
    }

    @Test
    void parsesValidRecommendationResultFixture() throws IOException {
        String sampleJson = loadFixture("/fixtures/recommendation-result-sample.json");

        ExecutionResult result = mapper.parseRecommendationResult(sampleJson);

        assertEquals("result-event-51", result.eventId());
        assertEquals("execution-example-51", result.executionId());
        assertEquals("recommendation-example-51", result.recommendationId());
        assertEquals("run-example", result.runId());
        assertEquals("Gelfgat-m", result.accountId());
        assertEquals("bollinger-bands-gelfgat", result.strategyId());
        assertEquals("SBER", result.ticker());
        assertEquals(51L, result.sequenceNumber());
        assertEquals("EXECUTED", result.executionStatus());
        assertEquals(10, result.portfolioPositionShares());
    }

    @Test
    void rejectsRecommendationResultWithWrongEventType() throws IOException {
        String invalid = loadFixture("/fixtures/recommendation-result-sample.json")
                .replace("strategy.recommendation.result", "market.candle.closed");

        assertThrows(InvalidEventContractException.class,
                () -> mapper.parseRecommendationResult(invalid));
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
