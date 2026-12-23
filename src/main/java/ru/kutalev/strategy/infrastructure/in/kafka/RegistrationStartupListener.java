package ru.kutalev.strategy.infrastructure.in.kafka;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.event.ConsumerFailedToStartEvent;
import org.springframework.kafka.event.NonResponsiveConsumerEvent;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.stereotype.Component;
import ru.kutalev.strategy.application.port.in.RegisterAccountUseCase;
import ru.kutalev.strategy.domain.model.RegistrationStatus;
import ru.kutalev.strategy.infrastructure.config.StrategyAppProperties;
import ru.kutalev.strategy.infrastructure.out.kafka.KafkaHealthTracker;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class RegistrationStartupListener implements ConsumerAwareRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(RegistrationStartupListener.class);

    private final RegisterAccountUseCase registerAccountUseCase;
    private final StrategyAppProperties properties;
    private final KafkaHealthTracker healthTracker;
    private final AtomicBoolean registrationInitiated = new AtomicBoolean(false);
    private final AtomicBoolean candlesSeekDone = new AtomicBoolean(false);
    private final AtomicBoolean executionResultsSeekDone = new AtomicBoolean(false);

    public RegistrationStartupListener(
            RegisterAccountUseCase registerAccountUseCase,
            StrategyAppProperties properties,
            KafkaHealthTracker healthTracker
    ) {
        this.registerAccountUseCase = registerAccountUseCase;
        this.properties = properties;
        this.healthTracker = healthTracker;
    }

    @Override
    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        String registrationResultTopic = properties.getKafka().getTopics().getRegistrationResult();
        List<TopicPartition> regPartitions = partitions.stream()
                .filter(tp -> registrationResultTopic.equals(tp.topic()))
                .toList();
        if (!regPartitions.isEmpty()) {
            healthTracker.markUp();
            if (registerAccountUseCase.getRegistrationState().getStatus() == RegistrationStatus.NOT_REGISTERED
                    && registrationInitiated.compareAndSet(false, true)) {
                // Jump to the tail of account.registration.result before sending a fresh request,
                // so we don't spend minutes reading hundreds of thousands of old responses from other students.
                consumer.seekToEnd(regPartitions);
                for (TopicPartition tp : regPartitions) {
                    long endOffset = consumer.position(tp);
                    log.info("Positioned {} at end offset {} before sending registration request", tp, endOffset);
                }
                try {
                    registerAccountUseCase.initiateRegistration();
                } catch (Exception ex) {
                    registrationInitiated.set(false);
                    log.error("Failed to initiate registration; will retry on next assignment: {}", ex.getMessage());
                }
            }
        }

        String candlesTopic = properties.getKafka().getTopics().getCandles();
        List<TopicPartition> candlePartitions = partitions.stream()
                .filter(tp -> candlesTopic != null && !candlesTopic.isBlank() && candlesTopic.equals(tp.topic()))
                .toList();
        if (!candlePartitions.isEmpty()
                && properties.getKafka().isSeekCandlesToEndOnStartup()
                && candlesSeekDone.compareAndSet(false, true)) {
            consumer.seekToEnd(candlePartitions);
            for (TopicPartition tp : candlePartitions) {
                long endOffset = consumer.position(tp);
                log.info("Seeked candle partition {} to live tail offset {}", tp, endOffset);
            }
        }

        String recResultTopic = properties.getKafka().getTopics().getRecommendationResult();
        List<TopicPartition> recResultPartitions = partitions.stream()
                .filter(tp -> recResultTopic != null && !recResultTopic.isBlank() && recResultTopic.equals(tp.topic()))
                .toList();
        if (!recResultPartitions.isEmpty()
                && properties.getKafka().isSeekCandlesToEndOnStartup()
                && executionResultsSeekDone.compareAndSet(false, true)) {
            consumer.seekToEnd(recResultPartitions);
            for (TopicPartition tp : recResultPartitions) {
                long endOffset = consumer.position(tp);
                log.info("Seeked recommendation result partition {} to live tail offset {}", tp, endOffset);
            }
        }
    }

    @EventListener
    public void onConsumerFailedToStart(ConsumerFailedToStartEvent event) {
        healthTracker.markDown("Kafka consumer failed to start");
        log.error("Kafka consumer failed to start; service continues running in DEGRADED state");
    }

    @EventListener
    public void onNonResponsiveConsumer(NonResponsiveConsumerEvent event) {
        healthTracker.markDown("Kafka consumer temporarily non-responsive");
        log.warn("Kafka consumer is temporarily non-responsive; waiting for broker recovery");
    }
}
