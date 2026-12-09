package ru.kutalev.strategy.application.service;

import ru.kutalev.strategy.application.port.in.GetHealthUseCase;
import ru.kutalev.strategy.application.port.out.BrokerHealthPort;
import ru.kutalev.strategy.domain.model.ComponentStatus;
import ru.kutalev.strategy.domain.model.HealthStatus;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

public class HealthService implements GetHealthUseCase {

    private final String serviceName;
    private final String version;
    private final BrokerHealthPort brokerHealthPort;

    public HealthService(
            String serviceName,
            String version,
            BrokerHealthPort brokerHealthPort
    ) {
        this.serviceName = Objects.requireNonNull(serviceName, "serviceName must not be null");
        this.version = Objects.requireNonNull(version, "version must not be null");
        this.brokerHealthPort = Objects.requireNonNull(brokerHealthPort, "brokerHealthPort must not be null");
    }

    @Override
    public HealthStatus getHealth() {
        Map<String, ComponentStatus> components = new LinkedHashMap<>();
        brokerHealthPort.checkBrokerHealth()
                .ifPresent(status -> components.put("messageBroker", status));
        return HealthStatus.fromComponents(serviceName, version, components);
    }
}
