package ru.kutalev.strategy.infrastructure.out.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.RegistrationState;
import ru.kutalev.strategy.infrastructure.config.StrategyAppProperties;
import ru.kutalev.strategy.infrastructure.kafka.dto.EventEnvelopeDto;
import ru.kutalev.strategy.infrastructure.kafka.dto.HeartbeatPayloadDto;
import ru.kutalev.strategy.infrastructure.kafka.dto.RecommendationCreatedPayloadDto;
import ru.kutalev.strategy.infrastructure.kafka.dto.RegistrationRequestPayloadDto;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public class KafkaMessagePublisherAdapter implements MessagePublisherPort {

    private static final Logger log = LoggerFactory.getLogger(KafkaMessagePublisherAdapter.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final StrategyAppProperties properties;
    private final KafkaHealthTracker healthTracker;

    public KafkaMessagePublisherAdapter(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            StrategyAppProperties properties,
            KafkaHealthTracker healthTracker
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.healthTracker = healthTracker;
    }

    @Override
    public void publishRegistrationRequest(String requestEventId) {
        StrategyAppProperties.Account account = properties.getAccount();
        RegistrationRequestPayloadDto payload = new RegistrationRequestPayloadDto(
                account.getSecretKey(),
                account.getAccountId(),
                account.getAccountName(),
                account.getGroupId(),
                account.getStrategyId(),
                account.getStrategyName(),
                properties.getServiceName(),
                account.getDescription()
        );
        EventEnvelopeDto<RegistrationRequestPayloadDto> envelope = new EventEnvelopeDto<>(
                requestEventId,
                "account.registration.request",
                EventEnvelopeDto.SCHEMA_VERSION_1_0,
                utcNow(),
                requestEventId,
                null,
                properties.getServiceName(),
                payload
        );
        sendSync(properties.getKafka().getTopics().getRegistrationRequest(), properties.getServiceName(), envelope);
        log.info("Registration request sent: eventId={}, accountId={}, groupId={}, strategyId={}, serviceName={}",
                requestEventId, account.getAccountId(), account.getGroupId(),
                account.getStrategyId(), properties.getServiceName());
    }

    @Override
    public void publishHeartbeat(RegistrationState state) {
        StrategyAppProperties.Account account = properties.getAccount();
        String eventId = UUID.randomUUID().toString();
        String now = utcNow();
        HeartbeatPayloadDto payload = new HeartbeatPayloadDto(
                account.getSecretKey(),
                account.getAccountId(),
                account.getGroupId(),
                account.getStrategyId(),
                properties.getServiceName(),
                state.getInstanceId(),
                "UP",
                state.getStartedAt().truncatedTo(ChronoUnit.MILLIS).toString(),
                now,
                state.getProcessedCandles(),
                state.getPublishedRecommendations(),
                state.getLastProcessedSequenceNumber(),
                Map.of("appVersion", properties.getVersion())
        );
        EventEnvelopeDto<HeartbeatPayloadDto> envelope = new EventEnvelopeDto<>(
                eventId,
                "account.service.heartbeat",
                EventEnvelopeDto.SCHEMA_VERSION_1_0,
                now,
                eventId,
                null,
                properties.getServiceName(),
                payload
        );
        sendSync(properties.getKafka().getTopics().getHeartbeat(), properties.getServiceName(), envelope);
        log.debug("Heartbeat sent: eventId={}, processedCandles={}, publishedRecommendations={}, lastSeq={}",
                eventId, state.getProcessedCandles(), state.getPublishedRecommendations(),
                state.getLastProcessedSequenceNumber());
    }

    @Override
    public void publishRecommendation(Recommendation recommendation) {
        StrategyAppProperties.Account account = properties.getAccount();
        String eventId = UUID.randomUUID().toString();
        RecommendationCreatedPayloadDto payload = new RecommendationCreatedPayloadDto(
                recommendation.recommendationId(),
                recommendation.sourceEventId(),
                recommendation.runId(),
                account.getSecretKey(),
                account.getStrategyId(),
                account.getAccountId(),
                account.getGroupId(),
                recommendation.ticker(),
                recommendation.sequenceNumber(),
                recommendation.signal().name(),
                recommendation.confidence(),
                recommendation.suggestedQuantity(),
                recommendation.dataQuality().name(),
                recommendation.reason(),
                recommendation.processingTimeMs(),
                recommendation.metadata()
        );
        EventEnvelopeDto<RecommendationCreatedPayloadDto> envelope = new EventEnvelopeDto<>(
                eventId,
                "strategy.recommendation.created",
                EventEnvelopeDto.SCHEMA_VERSION_1_0,
                utcNow(),
                recommendation.correlationId(),
                recommendation.causationId(),
                properties.getServiceName(),
                payload
        );
        sendSync(properties.getKafka().getTopics().getRecommendationCreated(), recommendation.sourceEventId(), envelope);
    }

    private void sendSync(String topic, String key, Object envelope) {
        String json = objectMapper.writeValueAsString(envelope);
        try {
            kafkaTemplate.send(topic, key, json)
                         .get(properties.getKafka().getSendTimeoutSeconds(), TimeUnit.SECONDS);
            healthTracker.markUp();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            healthTracker.markDown("Kafka publish interrupted");
            throw new IllegalStateException("Interrupted while publishing to topic " + topic, ex);
        } catch (Exception ex) {
            healthTracker.markDown("Kafka publish failed for topic " + topic);
            throw new IllegalStateException("Failed to publish message to topic " + topic, ex);
        }
    }

    private static String utcNow() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS).toString();
    }
}
