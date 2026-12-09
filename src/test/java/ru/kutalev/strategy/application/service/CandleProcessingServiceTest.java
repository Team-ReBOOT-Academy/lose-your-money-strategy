package ru.kutalev.strategy.application.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.TradingSignal;
import ru.kutalev.strategy.domain.strategy.HoldTradingStrategy;
import ru.kutalev.strategy.infrastructure.kafka.mapper.EventContractMapper;
import ru.kutalev.strategy.infrastructure.out.persistence.InMemoryStateRepositoryAdapter;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class CandleProcessingServiceTest {

    private MessagePublisherPort publisherPort;
    private LifecycleService lifecycleService;
    private CandleProcessingService processingService;
    private EventContractMapper contractMapper;

    @BeforeEach
    void setUp() {
        publisherPort = mock(MessagePublisherPort.class);
        lifecycleService = new LifecycleService(publisherPort);
        processingService = new CandleProcessingService(
                new HoldTradingStrategy(),
                new InMemoryStateRepositoryAdapter(),
                publisherPort,
                lifecycleService
        );
        contractMapper = new EventContractMapper(JsonMapper.builder().build());
    }

    @Test
    void convertsValidCandleIntoHoldRecommendationWithFullLinkage() throws IOException {
        registerAccountSuccessfully();
        Candle candle = contractMapper.parseAndValidateCandle(loadSampleCandle());

        Optional<Recommendation> result = processingService.process(candle);

        assertTrue(result.isPresent());
        Recommendation rec = result.get();
        assertNotNull(rec.recommendationId());
        assertEquals("candle-sample-51", rec.sourceEventId());
        assertEquals("run-example-SBER-000051", rec.correlationId());
        assertEquals("candle-sample-51", rec.causationId());
        assertEquals("run-example", rec.runId());
        assertEquals("SBER", rec.ticker());
        assertEquals(51L, rec.sequenceNumber());
        assertEquals(TradingSignal.HOLD, rec.signal());
        assertEquals(0.0, rec.confidence());
        assertEquals(0, rec.suggestedQuantity());
        assertEquals(DataQuality.OK, rec.dataQuality());
        assertFalse(rec.reason().isBlank());
        assertTrue(rec.processingTimeMs() >= 0);

        ArgumentCaptor<Recommendation> captor = ArgumentCaptor.forClass(Recommendation.class);
        verify(publisherPort, times(1)).publishRecommendation(captor.capture());
        assertEquals(rec.recommendationId(), captor.getValue().recommendationId());
        assertEquals(1L, lifecycleService.getRegistrationState().getProcessedCandles());
        assertEquals(1L, lifecycleService.getRegistrationState().getPublishedRecommendations());
        assertEquals(51L, lifecycleService.getRegistrationState().getLastProcessedSequenceNumber());
    }

    @Test
    void skipsDuplicateCandleByEventId() throws IOException {
        registerAccountSuccessfully();
        Candle candle = contractMapper.parseAndValidateCandle(loadSampleCandle());

        Optional<Recommendation> first = processingService.process(candle);
        Optional<Recommendation> second = processingService.process(candle);

        assertTrue(first.isPresent());
        assertTrue(second.isEmpty());
        verify(publisherPort, times(1)).publishRecommendation(any());
    }

    @Test
    void marksOutOfOrderCandleAsDegraded() throws IOException {
        registerAccountSuccessfully();
        String baseJson = loadSampleCandle();
        Candle seq51 = contractMapper.parseAndValidateCandle(baseJson);
        Candle seq50 = contractMapper.parseAndValidateCandle(
                baseJson.replace("candle-sample-51", "candle-sample-50")
                        .replace("\"sequenceNumber\": 51", "\"sequenceNumber\": 50")
        );

        processingService.process(seq51);
        Optional<Recommendation> outOfOrder = processingService.process(seq50);

        assertTrue(outOfOrder.isPresent());
        assertEquals(DataQuality.DEGRADED, outOfOrder.get().dataQuality());
        assertEquals(TradingSignal.HOLD, outOfOrder.get().signal());
    }

    @Test
    void doesNotPublishRecommendationWhenRegistrationRejected() throws IOException {
        lifecycleService.initiateRegistration();
        String reqId = lifecycleService.getRegistrationState().getPendingRequestEventId();
        lifecycleService.handleRegistrationResult(reqId, "REJECTED", "Invalid secretKey");

        Candle candle = contractMapper.parseAndValidateCandle(loadSampleCandle());
        Optional<Recommendation> result = processingService.process(candle);

        assertTrue(result.isEmpty());
        verify(publisherPort, never()).publishRecommendation(any());
    }

    private void registerAccountSuccessfully() {
        lifecycleService.initiateRegistration();
        String reqId = lifecycleService.getRegistrationState().getPendingRequestEventId();
        lifecycleService.handleRegistrationResult(reqId, "REGISTERED", "Account service has been registered.");
    }

    private String loadSampleCandle() throws IOException {
        try (InputStream in = getClass().getResourceAsStream("/fixtures/candle-closed-sample.json")) {
            if (in == null) {
                throw new IllegalStateException("Fixture not found");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
