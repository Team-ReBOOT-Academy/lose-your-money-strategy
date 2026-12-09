package ru.kutalev.strategy.domain.model;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

public record HealthStatus(
        ServiceStatus status,
        String service,
        String version,
        Map<String, ComponentStatus> components
) {
    public HealthStatus {
        Objects.requireNonNull(status, "Service status must not be null");
        if (service == null || service.isBlank()) {
            throw new IllegalArgumentException("Service name must not be blank");
        }
        if (version == null || version.isBlank()) {
            throw new IllegalArgumentException("Service version must not be blank");
        }
        components = components == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(components));
    }

    public static HealthStatus fromComponents(
            String service,
            String version,
            Map<String, ComponentStatus> components
    ) {
        Map<String, ComponentStatus> safeComponents = components == null ? Map.of() : components;
        boolean hasDown = safeComponents.values().stream()
                                        .anyMatch(component -> component.status() == ComponentState.DOWN);
        ServiceStatus overallStatus = hasDown ? ServiceStatus.DEGRADED : ServiceStatus.UP;
        return new HealthStatus(overallStatus, service, version, safeComponents);
    }
}
