package ru.kutalev.strategy.controllers;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.kutalev.strategy.dto.Health;

import java.util.Map;

@RestController
@RequestMapping("/health")
public class HealthController {
    @Value("${service.name}")
    private String serviceName;

    @Value("${app.version}")
    private String version;


    @GetMapping
    public Health getHealth() {
        return new Health(
                "UP",
                serviceName,
                version,
                Map.of()
        );
    }
}
