package ru.kutalev.strategy;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {"app.kafka.enabled=false", "app.db.enabled=false"})
class LoseYourMoneyStrategyApplicationTests {

	@Test
	void contextLoads() {
	}

}
