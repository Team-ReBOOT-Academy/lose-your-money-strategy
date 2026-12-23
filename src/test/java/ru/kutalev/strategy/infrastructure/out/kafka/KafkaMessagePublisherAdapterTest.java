package ru.kutalev.strategy.infrastructure.out.kafka;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import ru.kutalev.strategy.domain.model.ComponentState;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.RegistrationState;
import ru.kutalev.strategy.domain.model.TradingSignal;
import ru.kutalev.strategy.infrastructure.config.StrategyAppProperties;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaMessagePublisherAdapterTest {

    private KafkaTemplate<String, String> kafkaTemplate;
    private ObjectMapper objectMapper;
    private StrategyAppProperties properties;
    private KafkaHealthTracker healthTracker;
    private KafkaMessagePublisherAdapter adapter;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        kafkaTemplate = mock(KafkaTemplate.class);
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        objectMapper = JsonMapper.builder().build();
        properties = new StrategyAppProperties();
        properties.setServiceName("lose-your-money-strategy");
        properties.setVersion("1.0.0");
        properties.getAccount().setSecretKey("test-secret-key");
        properties.getAccount().setAccountId("Gelfgat-m");
        properties.getAccount().setAccountName("Гельфгат");
        properties.getAccount().setGroupId("МПБ-401");
        properties.getAccount().setStrategyId("bollinger-bands-gelfgat");
        properties.getAccount().setStrategyName("Bollinger Bands Intraday");
        properties.getAccount().setDescription("Intraday Bollinger Bands strategy");

        healthTracker = new KafkaHealthTracker(true);
        adapter = new KafkaMessagePublisherAdapter(kafkaTemplate, objectMapper, properties, healthTracker);
    }

    @Test
    void serializesAndPublishesRecommendationMatchingPlatformContract() {
        Recommendation recommendation = new Recommendation(
                "rec-101",
                "candle-ev-101",
                "run-1-SBER-000101",
                "candle-ev-101",
                "run-1",
                "SBER",
                101L,
                TradingSignal.HOLD,
                0.0,
                0,
                DataQuality.OK,
                "Учебная заглушка HOLD",
                7L,
                Map.of("phase", "WARMUP", "warmupCurrent", 1)
        );

        adapter.publishRecommendation(recommendation);

        ArgumentCaptor<String> topicCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(topicCaptor.capture(), keyCaptor.capture(), jsonCaptor.capture());

        assertThat(topicCaptor.getValue()).isEqualTo("strategy.recommendation.created");
        assertThat(keyCaptor.getValue()).isEqualTo("candle-ev-101");
        assertThat(healthTracker.checkBrokerHealth()).isPresent();
        assertThat(healthTracker.checkBrokerHealth().get().status()).isEqualTo(ComponentState.UP);

        JsonNode root = objectMapper.readTree(jsonCaptor.getValue());
        assertThat(root.get("eventId").asString()).isNotBlank();
        assertThat(root.get("eventType").asString()).isEqualTo("strategy.recommendation.created");
        assertThat(root.get("schemaVersion").asString()).isEqualTo("1.0");
        assertThat(Instant.parse(root.get("occurredAt").asString())).isNotNull();
        assertThat(root.get("correlationId").asString()).isEqualTo("run-1-SBER-000101");
        assertThat(root.get("causationId").asString()).isEqualTo("candle-ev-101");
        assertThat(root.get("producer").asString()).isEqualTo("lose-your-money-strategy");

        JsonNode payload = root.get("payload");
        assertThat(payload.get("recommendationId").asString()).isEqualTo("rec-101");
        assertThat(payload.get("sourceEventId").asString()).isEqualTo("candle-ev-101");
        assertThat(payload.get("runId").asString()).isEqualTo("run-1");
        assertThat(payload.get("secretKey").asString()).isEqualTo("test-secret-key");
        assertThat(payload.get("strategyId").asString()).isEqualTo("bollinger-bands-gelfgat");
        assertThat(payload.get("accountId").asString()).isEqualTo("Gelfgat-m");
        assertThat(payload.get("groupId").asString()).isEqualTo("МПБ-401");
        assertThat(payload.get("instrument").isString()).isTrue();
        assertThat(payload.get("instrument").asString()).isEqualTo("SBER");
        assertThat(payload.get("sequenceNumber").asLong()).isEqualTo(101L);
        assertThat(payload.get("signal").asString()).isEqualTo("HOLD");
        assertThat(payload.get("confidence").asDouble()).isEqualTo(0.0);
        assertThat(payload.get("suggestedQuantity").asInt()).isEqualTo(0);
        assertThat(payload.get("dataQuality").asString()).isEqualTo("OK");
        assertThat(payload.get("reason").asString()).isEqualTo("Учебная заглушка HOLD");
        assertThat(payload.get("processingTimeMs").asLong()).isEqualTo(7L);
        assertThat(payload.get("metadata").get("phase").asString()).isEqualTo("WARMUP");
    }

    @Test
    void serializesAndPublishesRegistrationRequestMatchingContract() {
        adapter.publishRegistrationRequest("reg-req-1");

        ArgumentCaptor<String> topicCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(topicCaptor.capture(), keyCaptor.capture(), jsonCaptor.capture());

        assertThat(topicCaptor.getValue()).isEqualTo("account.registration.request");
        assertThat(keyCaptor.getValue()).isEqualTo("lose-your-money-strategy");

        JsonNode root = objectMapper.readTree(jsonCaptor.getValue());
        assertThat(root.get("eventId").asString()).isEqualTo("reg-req-1");
        assertThat(root.get("eventType").asString()).isEqualTo("account.registration.request");
        assertThat(root.get("schemaVersion").asString()).isEqualTo("1.0");
        assertThat(root.get("correlationId").asString()).isEqualTo("reg-req-1");
        assertThat(root.get("causationId").isNull()).isTrue();
        assertThat(root.get("producer").asString()).isEqualTo("lose-your-money-strategy");

        JsonNode payload = root.get("payload");
        assertThat(payload.get("secretKey").asString()).isEqualTo("test-secret-key");
        assertThat(payload.get("accountId").asString()).isEqualTo("Gelfgat-m");
        assertThat(payload.get("accountName").asString()).isEqualTo("Гельфгат");
        assertThat(payload.get("groupId").asString()).isEqualTo("МПБ-401");
        assertThat(payload.get("strategyId").asString()).isEqualTo("bollinger-bands-gelfgat");
        assertThat(payload.get("strategyName").asString()).isEqualTo("Bollinger Bands Intraday");
        assertThat(payload.get("serviceName").asString()).isEqualTo("lose-your-money-strategy");
        assertThat(payload.get("description").asString()).isEqualTo("Intraday Bollinger Bands strategy");
    }

    @Test
    void serializesAndPublishesHeartbeatWithCounters() {
        RegistrationState state = new RegistrationState();
        state.recordCandleProcessed(55L);
        state.recordCandleProcessed(56L);
        state.recordRecommendationPublished();

        adapter.publishHeartbeat(state);

        ArgumentCaptor<String> topicCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(topicCaptor.capture(), keyCaptor.capture(), jsonCaptor.capture());

        assertThat(topicCaptor.getValue()).isEqualTo("account.service.heartbeat");
        assertThat(keyCaptor.getValue()).isEqualTo("lose-your-money-strategy");

        JsonNode root = objectMapper.readTree(jsonCaptor.getValue());
        assertThat(root.get("eventType").asString()).isEqualTo("account.service.heartbeat");
        assertThat(root.get("schemaVersion").asString()).isEqualTo("1.0");
        assertThat(root.get("producer").asString()).isEqualTo("lose-your-money-strategy");

        JsonNode payload = root.get("payload");
        assertThat(payload.get("secretKey").asString()).isEqualTo("test-secret-key");
        assertThat(payload.get("accountId").asString()).isEqualTo("Gelfgat-m");
        assertThat(payload.get("groupId").asString()).isEqualTo("МПБ-401");
        assertThat(payload.get("strategyId").asString()).isEqualTo("bollinger-bands-gelfgat");
        assertThat(payload.get("serviceName").asString()).isEqualTo("lose-your-money-strategy");
        assertThat(payload.get("instanceId").asString()).isEqualTo(state.getInstanceId());
        assertThat(payload.get("status").asString()).isEqualTo("UP");
        assertThat(payload.get("processedCandles").asLong()).isEqualTo(2L);
        assertThat(payload.get("publishedRecommendations").asLong()).isEqualTo(1L);
        assertThat(payload.get("lastProcessedSequenceNumber").asLong()).isEqualTo(56L);
        assertThat(payload.get("metadata").get("appVersion").asString()).isEqualTo("1.0.0");
    }

    @Test
    void marksHealthDownAndThrowsWhenBrokerPublishFails() {
        CompletableFuture<org.springframework.kafka.support.SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("Broker unavailable"));
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(failed);

        assertThatThrownBy(() -> adapter.publishRegistrationRequest("req-fail"))
                .isInstanceOf(IllegalStateException.class);
        assertThat(healthTracker.checkBrokerHealth()).isPresent();
        assertThat(healthTracker.checkBrokerHealth().get().status()).isEqualTo(ComponentState.DOWN);
    }
}
