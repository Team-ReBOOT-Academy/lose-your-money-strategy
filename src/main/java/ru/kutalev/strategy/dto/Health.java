package ru.kutalev.strategy.dto;

import org.springframework.context.annotation.Bean;
import ru.kutalev.strategy.components.ComponentHealth;

import java.util.Map;

public record Health(
        String status,
        String service,
        String version,
        Map<String, ComponentHealth> components
        ) {
}
