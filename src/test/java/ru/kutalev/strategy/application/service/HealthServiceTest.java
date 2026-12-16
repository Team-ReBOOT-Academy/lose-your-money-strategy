package ru.kutalev.strategy.application.service;

import org.junit.jupiter.api.Test;
import ru.kutalev.strategy.domain.model.ComponentState;
import ru.kutalev.strategy.domain.model.ComponentStatus;
import ru.kutalev.strategy.domain.model.HealthStatus;
import ru.kutalev.strategy.domain.model.ServiceStatus;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HealthServiceTest {

    @Test
    void returnsUpWithEmptyComponentsWhenBrokerDisabled() {
        HealthService service = new HealthService("lose-your-money-strategy", "1.0.0", Optional::empty);

        HealthStatus status = service.getHealth();

        assertEquals(ServiceStatus.UP, status.status());
        assertEquals("lose-your-money-strategy", status.service());
        assertEquals("1.0.0", status.version());
        assertTrue(status.components().isEmpty());
    }

    @Test
    void returnsDegradedWhenBrokerIsDown() {
        HealthService service = new HealthService(
                "lose-your-money-strategy",
                "1.0.0",
                () -> Optional.of(ComponentStatus.down("Broker unavailable"))
        );

        HealthStatus status = service.getHealth();

        assertEquals(ServiceStatus.DEGRADED, status.status());
        assertEquals(ComponentState.DOWN, status.components().get("messageBroker").status());
        assertEquals("Broker unavailable", status.components().get("messageBroker").details());
    }

    @Test
    void returnsDegradedWhenDatabaseIsDownAndBrokerIsUp() {
        HealthService service = new HealthService(
                "lose-your-money-strategy",
                "1.0.0",
                () -> Optional.of(ComponentStatus.up()),
                () -> Optional.of(ComponentStatus.down("Database unavailable"))
        );

        HealthStatus status = service.getHealth();

        assertEquals(ServiceStatus.DEGRADED, status.status());
        assertEquals(ComponentState.UP, status.components().get("messageBroker").status());
        assertEquals(ComponentState.DOWN, status.components().get("database").status());
    }
}
