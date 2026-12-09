package ru.kutalev.strategy.domain.model;

import java.util.Objects;

public record ComponentStatus(
        ComponentState status,
        String details
) {
    public ComponentStatus {
        Objects.requireNonNull(status, "Component status must not be null");
    }

    public static ComponentStatus up() {
        return new ComponentStatus(ComponentState.UP, null);
    }

    public static ComponentStatus up(String details) {
        return new ComponentStatus(ComponentState.UP, details);
    }

    public static ComponentStatus down(String details) {
        return new ComponentStatus(ComponentState.DOWN, details);
    }

    public static ComponentStatus unknown(String details) {
        return new ComponentStatus(ComponentState.UNKNOWN, details);
    }
}
