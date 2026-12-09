package ru.kutalev.strategy.application.port.out;

import ru.kutalev.strategy.domain.model.ComponentStatus;

import java.util.Optional;

public interface BrokerHealthPort {

    Optional<ComponentStatus> checkBrokerHealth();
}
