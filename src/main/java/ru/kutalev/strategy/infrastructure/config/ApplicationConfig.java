package ru.kutalev.strategy.infrastructure.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.kutalev.strategy.application.port.in.GetHealthUseCase;
import ru.kutalev.strategy.application.port.in.ProcessCandleUseCase;
import ru.kutalev.strategy.application.port.out.BrokerHealthPort;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.application.port.out.StateRepositoryPort;
import ru.kutalev.strategy.application.service.CandleProcessingService;
import ru.kutalev.strategy.application.service.HealthService;
import ru.kutalev.strategy.application.service.LifecycleService;
import ru.kutalev.strategy.domain.strategy.HoldTradingStrategy;
import ru.kutalev.strategy.domain.strategy.TradingStrategy;
import ru.kutalev.strategy.infrastructure.kafka.mapper.EventContractMapper;
import ru.kutalev.strategy.infrastructure.out.kafka.KafkaHealthTracker;
import ru.kutalev.strategy.infrastructure.out.kafka.NoOpMessagePublisherAdapter;
import ru.kutalev.strategy.infrastructure.out.persistence.InMemoryStateRepositoryAdapter;
import tools.jackson.databind.ObjectMapper;

@Configuration
@EnableConfigurationProperties(StrategyAppProperties.class)
public class ApplicationConfig {

    @Bean
    public KafkaHealthTracker kafkaHealthTracker(StrategyAppProperties properties) {
        return new KafkaHealthTracker(properties.getKafka().isEnabled());
    }

    @Bean
    @ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "false", matchIfMissing = true)
    public MessagePublisherPort noOpMessagePublisherPort() {
        return new NoOpMessagePublisherAdapter();
    }

    @Bean
    public StateRepositoryPort stateRepositoryPort() {
        return new InMemoryStateRepositoryAdapter();
    }

    @Bean
    public TradingStrategy tradingStrategy() {
        return new HoldTradingStrategy();
    }

    @Bean
    public EventContractMapper eventContractMapper(ObjectMapper objectMapper) {
        return new EventContractMapper(objectMapper);
    }

    @Bean
    public GetHealthUseCase getHealthUseCase(
            StrategyAppProperties properties,
            BrokerHealthPort brokerHealthPort
    ) {
        return new HealthService(properties.getServiceName(), properties.getVersion(), brokerHealthPort);
    }

    @Bean
    public LifecycleService lifecycleService(MessagePublisherPort messagePublisherPort) {
        return new LifecycleService(messagePublisherPort);
    }

    @Bean
    public ProcessCandleUseCase processCandleUseCase(
            TradingStrategy tradingStrategy,
            StateRepositoryPort stateRepositoryPort,
            MessagePublisherPort messagePublisherPort,
            LifecycleService lifecycleService
    ) {
        return new CandleProcessingService(
                tradingStrategy,
                stateRepositoryPort,
                messagePublisherPort,
                lifecycleService
        );
    }
}
