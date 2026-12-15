package ru.kutalev.strategy;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import ru.kutalev.strategy.infrastructure.config.DotEnvInitializer;

@SpringBootApplication
public class LoseYourMoneyStrategyApplication {

    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(LoseYourMoneyStrategyApplication.class);
        app.addInitializers(DotEnvInitializer.forWorkingDirectory());
        app.run(args);
    }

}
