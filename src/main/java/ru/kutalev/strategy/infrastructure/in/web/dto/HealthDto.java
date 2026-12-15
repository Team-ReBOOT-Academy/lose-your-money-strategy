package ru.kutalev.strategy.infrastructure.in.web.dto;

import java.util.Map;

public record HealthDto(
        String status,
        String service,
        String version,
        Map<String, ComponentHealthDto> components
) {
}
