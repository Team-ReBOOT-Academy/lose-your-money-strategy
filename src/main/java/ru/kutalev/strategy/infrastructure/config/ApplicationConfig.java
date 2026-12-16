package ru.kutalev.strategy.infrastructure.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.kutalev.strategy.application.port.in.GetHealthUseCase;
import ru.kutalev.strategy.application.port.out.BrokerHealthPort;
import ru.kutalev.strategy.application.port.out.DbHealthPort;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.application.port.out.StateRepositoryPort;
import ru.kutalev.strategy.application.service.CandleProcessingService;
import ru.kutalev.strategy.application.service.HealthService;
import ru.kutalev.strategy.application.service.LifecycleService;
import ru.kutalev.strategy.domain.strategy.BollingerBandsSettings;
import ru.kutalev.strategy.domain.strategy.BollingerBandsTradingStrategy;
import ru.kutalev.strategy.domain.strategy.HoldTradingStrategy;
import ru.kutalev.strategy.domain.strategy.TradingStrategy;
import ru.kutalev.strategy.infrastructure.kafka.mapper.EventContractMapper;
import ru.kutalev.strategy.infrastructure.out.kafka.KafkaHealthTracker;
import ru.kutalev.strategy.infrastructure.out.kafka.NoOpMessagePublisherAdapter;
import ru.kutalev.strategy.infrastructure.out.persistence.InMemoryStateRepositoryAdapter;
import tools.jackson.databind.ObjectMapper;

import java.util.Optional;

@Configuration
@EnableConfigurationProperties(StrategyAppProperties.class)
public class ApplicationConfig {

    private static final Logger log = LoggerFactory.getLogger(ApplicationConfig.class);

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
    @ConditionalOnProperty(name = "app.db.enabled", havingValue = "false", matchIfMissing = true)
    public StateRepositoryPort inMemoryStateRepositoryPort() {
        return new InMemoryStateRepositoryAdapter();
    }

    @Bean
    @ConditionalOnProperty(name = "app.db.enabled", havingValue = "false", matchIfMissing = true)
    public DbHealthPort disabledDbHealthPort() {
        return Optional::empty;
    }

    @Bean
    public TradingStrategy tradingStrategy(StrategyAppProperties properties) {
        StrategyAppProperties.Strategy strategyCfg = properties.getStrategy();
        if ("hold".equalsIgnoreCase(strategyCfg.getType())) {
            log.info("Configured TradingStrategy: HoldTradingStrategy");
            return new HoldTradingStrategy();
        }
        BollingerBandsSettings settings = new BollingerBandsSettings(
                strategyCfg.getWindowSize(),
                strategyCfg.getStdDevMultiplier(),
                strategyCfg.getOrderQuantityLots(),
                strategyCfg.getMinBandwidthRatio()
        );
        log.info("Configured TradingStrategy: BollingerBandsTradingStrategy(windowSize={}, stdDevMultiplier={}, orderQuantityLots={}, minBandwidthRatio={})",
                settings.windowSize(), settings.stdDevMultiplier(),
                settings.orderQuantityLots(), settings.minBandwidthRatio());
        return new BollingerBandsTradingStrategy(settings);
    }

    @Bean
    public EventContractMapper eventContractMapper(ObjectMapper objectMapper) {
        return new EventContractMapper(objectMapper);
    }

    @Bean
    public GetHealthUseCase getHealthUseCase(
            StrategyAppProperties properties,
            BrokerHealthPort brokerHealthPort,
            DbHealthPort dbHealthPort
    ) {
        return new HealthService(properties.getServiceName(), properties.getVersion(), brokerHealthPort, dbHealthPort);
    }

    @Bean
    public LifecycleService lifecycleService(MessagePublisherPort messagePublisherPort) {
        return new LifecycleService(messagePublisherPort);
    }

    @Bean
    public CandleProcessingService candleProcessingService(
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
