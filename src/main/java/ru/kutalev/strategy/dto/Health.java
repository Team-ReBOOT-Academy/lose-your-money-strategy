package ru.kutalev.strategy.dto;

import java.util.Map;

public record Health(
        String status,
        String service,
        String version,
        Map<String, ComponentHealth> components
        ) {
}
