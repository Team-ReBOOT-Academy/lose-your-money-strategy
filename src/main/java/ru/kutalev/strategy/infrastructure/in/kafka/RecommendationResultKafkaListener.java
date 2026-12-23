package ru.kutalev.strategy.infrastructure.in.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import ru.kutalev.strategy.application.port.in.HandleExecutionResultUseCase;
import ru.kutalev.strategy.domain.model.ExecutionResult;
import ru.kutalev.strategy.infrastructure.config.StrategyAppProperties;
import ru.kutalev.strategy.infrastructure.kafka.mapper.EventContractMapper;
import ru.kutalev.strategy.infrastructure.kafka.mapper.InvalidEventContractException;
import ru.kutalev.strategy.infrastructure.out.kafka.KafkaHealthTracker;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class RecommendationResultKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(RecommendationResultKafkaListener.class);

    private final EventContractMapper contractMapper;
    private final HandleExecutionResultUseCase handleExecutionResultUseCase;
    private final KafkaHealthTracker healthTracker;
    private final StrategyAppProperties properties;

    public RecommendationResultKafkaListener(
            EventContractMapper contractMapper,
            HandleExecutionResultUseCase handleExecutionResultUseCase,
            KafkaHealthTracker healthTracker,
            StrategyAppProperties properties
    ) {
        this.contractMapper = contractMapper;
        this.handleExecutionResultUseCase = handleExecutionResultUseCase;
        this.healthTracker = healthTracker;
        this.properties = properties;
    }

    @KafkaListener(
            id = "recommendationResultListener",
            topics = "${app.kafka.topics.recommendation-result:strategy.recommendation.result}",
            groupId = "${app.kafka.group-id}.answers",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onRecommendationResult(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        healthTracker.markUp();
        try {
            ExecutionResult result = contractMapper.parseRecommendationResult(record.value());
            StrategyAppProperties.Account account = properties.getAccount();
            if (!account.getAccountId().equals(result.accountId())
                    || !account.getStrategyId().equals(result.strategyId())) {
                return;
            }
            handleExecutionResultUseCase.handle(result);
        } catch (InvalidEventContractException ex) {
            log.warn("Ignoring malformed recommendation result: topic={}, partition={}, offset={}, reason={}",
                    record.topic(), record.partition(), record.offset(), ex.getMessage());
        } catch (Exception ex) {
            log.error("Unexpected error handling recommendation result: topic={}, partition={}, offset={}",
                    record.topic(), record.partition(), record.offset(), ex);
        } finally {
            acknowledgment.acknowledge();
        }
    }
}
