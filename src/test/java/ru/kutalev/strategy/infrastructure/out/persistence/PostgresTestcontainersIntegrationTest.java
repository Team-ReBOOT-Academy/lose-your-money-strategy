package ru.kutalev.strategy.infrastructure.out.persistence;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.application.service.CandleProcessingService;
import ru.kutalev.strategy.application.service.LifecycleService;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.ComponentState;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.TradingSignal;
import ru.kutalev.strategy.domain.strategy.BollingerBandsSettings;
import ru.kutalev.strategy.domain.strategy.BollingerBandsTradingStrategy;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Full integration test against a real PostgreSQL 16 Docker container via Testcontainers.
 * Automatically skipped when Docker daemon is unavailable (disabledWithoutDocker = true).
 */
@Testcontainers(disabledWithoutDocker = true)
class PostgresTestcontainersIntegrationTest {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine")
            .withDatabaseName("strategy_it_db")
            .withUsername("strategy")
            .withPassword("strategy_it_pass");

    @Test
    void runsFlywayOnRealPostgres16AndRecoversStateAfterRestart() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(POSTGRES.getJdbcUrl());
        config.setUsername(POSTGRES.getUsername());
        config.setPassword(POSTGRES.getPassword());

        try (HikariDataSource ds = new HikariDataSource(config)) {
            Flyway.configure()
                    .dataSource(ds)
                    .locations("classpath:db/migration")
                    .load()
                    .migrate();

            JdbcTemplate jdbc = new JdbcTemplate(ds);
            TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
            var mapper = JsonMapper.builder().build();

            PostgresStateRepositoryAdapter repo1 = new PostgresStateRepositoryAdapter(jdbc, tx, mapper);
            assertThat(repo1.checkDatabaseHealth()).isPresent();
            assertThat(repo1.checkDatabaseHealth().get().status()).isEqualTo(ComponentState.UP);

            MessagePublisherPort pub1 = mock(MessagePublisherPort.class);
            CandleProcessingService svc1 = newService(repo1, pub1);

            Candle last = null;
            for (int i = 1; i <= 20; i++) {
                last = candle(i, (i % 3 == 0) ? "99.50" : (i % 3 == 1 ? "100.00" : "100.50"));
                svc1.process(last);
            }

            // Simulate full restart on real PostgreSQL 16
            PostgresStateRepositoryAdapter repo2 = new PostgresStateRepositoryAdapter(jdbc, tx, mapper);
            MessagePublisherPort pub2 = mock(MessagePublisherPort.class);
            CandleProcessingService svc2 = newService(repo2, pub2);

            // Redelivering candle #20 produces no duplicate
            Optional<Recommendation> dup = svc2.process(last);
            assertThat(dup).isEmpty();
            verify(pub2, times(0)).publishRecommendation(any());

            // Candle #21 triggers BUY immediately with restored 20-candle window
            Recommendation buy = svc2.process(candle(21, "88.00")).orElseThrow();
            assertThat(buy.signal()).isEqualTo(TradingSignal.BUY);
            verify(pub2, times(1)).publishRecommendation(buy);

            Integer recCount = jdbc.queryForObject("SELECT COUNT(1) FROM recommendations", Integer.class);
            assertThat(recCount).isEqualTo(21);
        }
    }

    private static CandleProcessingService newService(
            PostgresStateRepositoryAdapter repo,
            MessagePublisherPort publisher
    ) {
        LifecycleService lifecycle = new LifecycleService(publisher);
        lifecycle.initiateRegistration();
        String reqId = lifecycle.getRegistrationState().getPendingRequestEventId();
        lifecycle.handleRegistrationResult(reqId, reqId, "REGISTERED", "OK");
        return new CandleProcessingService(
                new BollingerBandsTradingStrategy(BollingerBandsSettings.defaults()),
                repo,
                publisher,
                lifecycle
        );
    }

    private static Candle candle(long seq, String closePrice) {
        BigDecimal price = new BigDecimal(closePrice);
        return new Candle(
                "tc-ev-" + seq,
                "tc-corr-" + seq,
                "run-tc-16",
                "SBER",
                "",
                "RUB",
                10,
                "1m",
                seq,
                Instant.parse("2026-04-03T08:00:00Z").plusSeconds(seq * 60),
                LocalDate.of(2026, 4, 3),
                "MAIN_SESSION",
                price,
                price.add(new BigDecimal("0.20")),
                price.subtract(new BigDecimal("0.20")),
                price,
                1000L,
                false
        );
    }
}
