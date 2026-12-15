package ru.kutalev.strategy.infrastructure.in.web;

import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.kutalev.strategy.application.port.in.GetHealthUseCase;
import ru.kutalev.strategy.domain.model.HealthStatus;
import ru.kutalev.strategy.infrastructure.in.web.dto.ComponentHealthDto;
import ru.kutalev.strategy.infrastructure.in.web.dto.HealthDto;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/health")
public class HealthController {

    private final GetHealthUseCase getHealthUseCase;

    public HealthController(GetHealthUseCase getHealthUseCase) {
        this.getHealthUseCase = getHealthUseCase;
    }

    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public HealthDto getHealth() {
        HealthStatus healthStatus = getHealthUseCase.getHealth();
        Map<String, ComponentHealthDto> components = new LinkedHashMap<>();
        healthStatus.components().forEach((name, status) ->
                components.put(name, new ComponentHealthDto(status.status().name(), status.details()))
        );
        return new HealthDto(
                healthStatus.status().name(),
                healthStatus.service(),
                healthStatus.version(),
                components
        );
    }
}
