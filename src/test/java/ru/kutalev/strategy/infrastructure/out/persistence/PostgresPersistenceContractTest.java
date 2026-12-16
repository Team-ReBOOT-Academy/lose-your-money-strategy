package ru.kutalev.strategy.infrastructure.out.persistence;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.application.service.CandleProcessingService;
import ru.kutalev.strategy.application.service.HealthService;
import ru.kutalev.strategy.application.service.LifecycleService;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.ComponentState;
import ru.kutalev.strategy.domain.model.ComponentStatus;
import ru.kutalev.strategy.domain.model.ExecutionResult;
import ru.kutalev.strategy.domain.model.HealthStatus;
import ru.kutalev.strategy.domain.model.InstrumentKey;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.ServiceStatus;
import ru.kutalev.strategy.domain.model.StrategyState;
import ru.kutalev.strategy.domain.model.TradingSignal;
import ru.kutalev.strategy.domain.strategy.BollingerBandsSettings;
import ru.kutalev.strategy.domain.strategy.BollingerBandsTradingStrategy;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Verifies Flyway migrations, UNIQUE(source_event_id), ACID transaction rollback,
 * pending-publish retry, execution-result persistence, and full restart state recovery
 * against a fresh SQL database in PostgreSQL compatibility mode (always runs in mvn test).
 */
class PostgresPersistenceContractTest {

    private static final String RUN_ID = "run-pg-stage5";
    private static final String TICKER = "SBER";
    private static final LocalDate DAY = LocalDate.of(2026, 4, 3);

    private HikariDataSource dataSource;
    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        String dbName = "strategy_stage5_" + UUID.randomUUID().toString().replace("-", "");
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:h2:mem:" + dbName + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1");
        config.setUsername("sa");
        config.setPassword("");
        dataSource = new HikariDataSource(config);

        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration")
                .load()
                .migrate();

        jdbcTemplate = new JdbcTemplate(dataSource);
        transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        objectMapper = JsonMapper.builder().build();
    }

    @AfterEach
    void tearDown() {
        if (dataSource != null) {
            dataSource.close();
        }
    }

    @Test
    void flywayCreatesSchemaFromScratchAndHealthReportsDatabaseUp() {
        Integer appliedMigrations = jdbcTemplate.queryForObject(
                "SELECT COUNT(1) FROM flyway_schema_history WHERE success = true",
                Integer.class
        );
        assertThat(appliedMigrations).isGreaterThanOrEqualTo(1);

        PostgresStateRepositoryAdapter repo = newRepository();
        HealthService healthService = new HealthService(
                "lose-your-money-strategy",
                "1.0.0",
                () -> Optional.of(ComponentStatus.up()),
                repo
        );

        HealthStatus health = healthService.getHealth();
        assertThat(health.status()).isEqualTo(ServiceStatus.UP);
        assertThat(health.components().get("database").status()).isEqualTo(ComponentState.UP);
    }

    @Test
    void enforcesUniqueSourceEventIdAndLinksRecommendationToIncomingCandle() {
        PostgresStateRepositoryAdapter repo = newRepository();
        MessagePublisherPort publisher = mock(MessagePublisherPort.class);
        CandleProcessingService service = newRegisteredService(repo, publisher);

        Recommendation rec = service.process(candle(1, "100.00", "MAIN_SESSION")).orElseThrow();

        String joinedTicker = jdbcTemplate.queryForObject(
                """
                SELECT c.ticker
                FROM recommendations r
                JOIN incoming_candles c ON r.source_event_id = c.event_id
                WHERE r.recommendation_id = ?
                """,
                String.class,
                rec.recommendationId()
        );
        assertThat(joinedTicker).isEqualTo(TICKER);

        assertThatThrownBy(() -> jdbcTemplate.update(
                """
                INSERT INTO recommendations
                    (recommendation_id, source_event_id, correlation_id, causation_id, run_id, ticker,
                     sequence_number, signal, confidence, suggested_quantity, data_quality, reason,
                     processing_time_ms, metadata_json, publish_status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                UUID.randomUUID().toString(), rec.sourceEventId(), rec.correlationId(), rec.causationId(),
                rec.runId(), rec.ticker(), rec.sequenceNumber(), "HOLD", 0.0, 0, "OK", "dup", 0L, "{}", "PENDING"
        )).isInstanceOf(DuplicateKeyException.class);
    }

    @Test
    void rollsBackStateAndCandleAtomicallyWhenEvaluationFails() {
        PostgresStateRepositoryAdapter repo = newRepository();

        assertThatThrownBy(() -> repo.processCandleAtomically(
                candle(1, "100.00", "MAIN_SESSION"),
                (state, quality) -> {
                    throw new IllegalStateException("Simulated strategy failure");
                }
        )).isInstanceOf(IllegalStateException.class);

        Integer candleCount = jdbcTemplate.queryForObject("SELECT COUNT(1) FROM incoming_candles", Integer.class);
        Integer recCount = jdbcTemplate.queryForObject("SELECT COUNT(1) FROM recommendations", Integer.class);
        Integer stateCount = jdbcTemplate.queryForObject("SELECT COUNT(1) FROM strategy_states", Integer.class);

        assertThat(candleCount).isZero();
        assertThat(recCount).isZero();
        assertThat(stateCount).isZero();
    }

    @Test
    void recoversWindowAndStateAfterSimulatedRestartAndPreventsDuplicateRecommendation() {
        // --- Process 20 candles before restart ---
        MessagePublisherPort publisherBefore = mock(MessagePublisherPort.class);
        PostgresStateRepositoryAdapter repoBefore = newRepository();
        CandleProcessingService serviceBefore = newRegisteredService(repoBefore, publisherBefore);

        Candle lastCandleBeforeRestart = null;
        for (int i = 1; i <= 20; i++) {
            Candle c = candle(i, oscillatingPrice(i), "MAIN_SESSION");
            serviceBefore.process(c);
            lastCandleBeforeRestart = c;
        }
        verify(publisherBefore, times(20)).publishRecommendation(any());

        // --- Simulate full JVM restart: brand-new adapter + strategy + service instances ---
        MessagePublisherPort publisherAfter = mock(MessagePublisherPort.class);
        PostgresStateRepositoryAdapter repoAfter = newRepository();
        CandleProcessingService serviceAfter = newRegisteredService(repoAfter, publisherAfter);

        List<StrategyState> restoredStates = repoAfter.loadAllStates();
        assertThat(restoredStates).hasSize(1);
        StrategyState restored = restoredStates.get(0);
        assertThat(restored.getLastSequenceNumber()).isEqualTo(20L);
        assertThat(restored.getCurrentTradingDate()).isEqualTo(DAY);
        assertThat(restored.getRecentCandles()).hasSize(20);

        // 1. Redelivery of candle #20 MUST NOT create a second recommendation or republish.
        Optional<Recommendation> redelivered = serviceAfter.process(lastCandleBeforeRestart);
        assertThat(redelivered).isEmpty();
        verify(publisherAfter, times(0)).publishRecommendation(any());
        Integer totalRecsAfterDup = jdbcTemplate.queryForObject("SELECT COUNT(1) FROM recommendations", Integer.class);
        assertThat(totalRecsAfterDup).isEqualTo(20);

        // 2. Candle #21 (sharp drop) continues immediately WITHOUT repeating warmup -> BUY!
        Recommendation nextAfterRestart = serviceAfter.process(candle(21, "88.00", "MAIN_SESSION")).orElseThrow();
        assertThat(nextAfterRestart.signal()).isEqualTo(TradingSignal.BUY);
        assertThat(nextAfterRestart.suggestedQuantity()).isEqualTo(1);
        assertThat(nextAfterRestart.confidence()).isBetween(0.1, 1.0);
        verify(publisherAfter, times(1)).publishRecommendation(nextAfterRestart);

        // 3. Compare against a continuous in-memory run with zero restarts -> identical decision!
        MessagePublisherPort refPublisher = mock(MessagePublisherPort.class);
        CandleProcessingService continuousRef = newRegisteredService(new InMemoryStateRepositoryAdapter(), refPublisher);
        for (int i = 1; i <= 20; i++) {
            continuousRef.process(candle(i, oscillatingPrice(i), "MAIN_SESSION"));
        }
        Recommendation ref21 = continuousRef.process(candle(21, "88.00", "MAIN_SESSION")).orElseThrow();
        assertThat(nextAfterRestart.signal()).isEqualTo(ref21.signal());
        assertThat(nextAfterRestart.confidence()).isEqualTo(ref21.confidence());
        assertThat(nextAfterRestart.suggestedQuantity()).isEqualTo(ref21.suggestedQuantity());
        assertThat(nextAfterRestart.metadata()).isEqualTo(ref21.metadata());
    }

    @Test
    void retriesPendingRecommendationWithSameIdWhenKafkaFailsAfterDbCommit() {
        PostgresStateRepositoryAdapter repo = newRepository();
        MessagePublisherPort failingPublisher = mock(MessagePublisherPort.class);
        doThrow(new IllegalStateException("Kafka temporarily down"))
                .when(failingPublisher).publishRecommendation(any());

        CandleProcessingService firstAttempt = newRegisteredService(repo, failingPublisher);
        Candle c = candle(1, "100.00", "MAIN_SESSION");
        assertThatThrownBy(() -> firstAttempt.process(c))
                .isInstanceOf(IllegalStateException.class);

        String savedRecId = repo.findRecommendationIdByEventId(c.eventId()).orElseThrow();
        String statusBeforeRetry = jdbcTemplate.queryForObject(
                "SELECT publish_status FROM recommendations WHERE recommendation_id = ?",
                String.class,
                savedRecId
        );
        assertThat(statusBeforeRetry).isEqualTo("PENDING");

        // Broker recovers -> redelivering same candle republishes the EXACT same recommendationId!
        MessagePublisherPort healthyPublisher = mock(MessagePublisherPort.class);
        CandleProcessingService retryService = newRegisteredService(newRepository(), healthyPublisher);
        Recommendation republished = retryService.process(c).orElseThrow();

        assertThat(republished.recommendationId()).isEqualTo(savedRecId);
        verify(healthyPublisher, times(1)).publishRecommendation(republished);
        Integer recCount = jdbcTemplate.queryForObject("SELECT COUNT(1) FROM recommendations", Integer.class);
        assertThat(recCount).isEqualTo(1);
        String statusAfterRetry = jdbcTemplate.queryForObject(
                "SELECT publish_status FROM recommendations WHERE recommendation_id = ?",
                String.class,
                savedRecId
        );
        assertThat(statusAfterRetry).isEqualTo("PUBLISHED");
    }

    @Test
    void persistsExecutionResultPositionAndRestoresItAcrossRestart() {
        MessagePublisherPort publisher = mock(MessagePublisherPort.class);
        CandleProcessingService serviceBefore = newRegisteredService(newRepository(), publisher);
        serviceBefore.process(candle(1, "100.00", "MAIN_SESSION"));

        ExecutionResult exec = new ExecutionResult(
                "exec-ev-1", "exec-1", "rec-1", RUN_ID,
                "Gelfgat-m", "bollinger-bands-gelfgat", TICKER,
                1L, "EXECUTED", 20 // 20 shares / lotSize 10 = 2 lots
        );
        assertThat(serviceBefore.handle(exec)).isTrue();
        assertThat(serviceBefore.handle(exec)).isFalse(); // duplicate skipped

        // Restart service -> FLATTEN must close exactly 2 lots!
        CandleProcessingService serviceAfter = newRegisteredService(newRepository(), publisher);
        StrategyState restored = newRepository().getOrCreateState(new InstrumentKey(RUN_ID, TICKER));
        assertThat(restored.getOpenPositionLots()).isEqualTo(2);

        Recommendation flatten = serviceAfter.process(candle(2, "101.00", "FLATTEN")).orElseThrow();
        assertThat(flatten.signal()).isEqualTo(TradingSignal.SELL);
        assertThat(flatten.suggestedQuantity()).isEqualTo(2);
        assertThat(flatten.metadata())
                .containsEntry("positionEffect", "CLOSE")
                .containsEntry("targetPosition", 0);
    }

    private PostgresStateRepositoryAdapter newRepository() {
        return new PostgresStateRepositoryAdapter(jdbcTemplate, transactionTemplate, objectMapper);
    }

    private CandleProcessingService newRegisteredService(
            ru.kutalev.strategy.application.port.out.StateRepositoryPort repo,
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

    private static String oscillatingPrice(int index) {
        return switch (index % 3) {
            case 0 -> "99.50";
            case 1 -> "100.00";
            default -> "100.50";
        };
    }

    private static Candle candle(long seq, String closePrice, String sessionPhase) {
        BigDecimal price = new BigDecimal(closePrice);
        return new Candle(
                "pg-ev-" + seq,
                "pg-corr-" + seq,
                RUN_ID,
                TICKER,
                "",
                "RUB",
                10,
                "1m",
                seq,
                Instant.parse("2026-04-03T08:00:00Z").plusSeconds(seq * 60),
                DAY,
                sessionPhase,
                price,
                price.add(new BigDecimal("0.20")),
                price.subtract(new BigDecimal("0.20")),
                price,
                1000L,
                false
        );
    }
}
