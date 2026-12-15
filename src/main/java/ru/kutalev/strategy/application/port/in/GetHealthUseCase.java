package ru.kutalev.strategy.application.port.in;

import ru.kutalev.strategy.domain.model.HealthStatus;

public interface GetHealthUseCase {

    HealthStatus getHealth();
}
