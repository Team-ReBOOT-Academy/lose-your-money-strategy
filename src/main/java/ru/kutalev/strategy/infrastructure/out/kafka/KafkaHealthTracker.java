package ru.kutalev.strategy.infrastructure.out.kafka;

import ru.kutalev.strategy.application.port.out.BrokerHealthPort;
import ru.kutalev.strategy.domain.model.ComponentStatus;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

public class KafkaHealthTracker implements BrokerHealthPort {

    private final boolean kafkaEnabled;
    private final AtomicReference<ComponentStatus> currentStatus;

    public KafkaHealthTracker(boolean kafkaEnabled) {
        this.kafkaEnabled = kafkaEnabled;
        this.currentStatus = new AtomicReference<>(
                ComponentStatus.unknown("Awaiting initial Kafka connection")
        );
    }

    public void markUp() {
        currentStatus.set(ComponentStatus.up());
    }

    public void markDown(String safeReason) {
        String details = (safeReason == null || safeReason.isBlank())
                ? "Broker temporarily unavailable"
                : safeReason;
        currentStatus.set(ComponentStatus.down(details));
    }

    @Override
    public Optional<ComponentStatus> checkBrokerHealth() {
        if (!kafkaEnabled) {
            return Optional.empty();
        }
        return Optional.of(currentStatus.get());
    }
}
