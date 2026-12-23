package ru.kutalev.strategy.infrastructure.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ru.kutalev.strategy.application.service.LifecycleService;
import ru.kutalev.strategy.domain.model.StrategyState;
import ru.kutalev.strategy.infrastructure.out.persistence.PostgresStateRepositoryAdapter;
import tools.jackson.databind.ObjectMapper;

import javax.sql.DataSource;
import java.util.List;

@Configuration
@ConditionalOnProperty(name = "app.db.enabled", havingValue = "true")
public class DatabaseConfig {

    private static final Logger log = LoggerFactory.getLogger(DatabaseConfig.class);

    @Bean(destroyMethod = "close")
    public HikariDataSource strategyDataSource(StrategyAppProperties properties) {
        StrategyAppProperties.Db db = properties.getDb();
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(db.getUrl());
        config.setUsername(db.getUsername());
        config.setPassword(db.getPassword());
        config.setMaximumPoolSize(10);
        config.setConnectionTimeout(5000);
        config.setPoolName("strategy-db-pool");
        log.info("Initializing PostgreSQL HikariDataSource for URL={}", sanitizeUrl(db.getUrl()));
        return new HikariDataSource(config);
    }

    @Bean
    public Flyway strategyFlyway(DataSource dataSource, StrategyAppProperties properties) {
        Flyway flyway = Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration")
                .load();
        if (properties.getDb().isFlywayEnabled()) {
            var result = flyway.migrate();
            log.info("Flyway migration completed: migrationsExecuted={}, targetSchemaVersion={}",
                    result.migrationsExecuted, result.targetSchemaVersion);
        }
        return flyway;
    }

    @Bean
    public JdbcTemplate strategyJdbcTemplate(DataSource dataSource, Flyway strategyFlyway) {
        return new JdbcTemplate(dataSource);
    }

    @Bean
    public PlatformTransactionManager strategyTransactionManager(DataSource dataSource) {
        return new DataSourceTransactionManager(dataSource);
    }

    @Bean
    public TransactionTemplate strategyTransactionTemplate(PlatformTransactionManager transactionManager) {
        return new TransactionTemplate(transactionManager);
    }

    @Bean
    public PostgresStateRepositoryAdapter postgresStateRepositoryAdapter(
            JdbcTemplate jdbcTemplate,
            TransactionTemplate transactionTemplate,
            ObjectMapper objectMapper
    ) {
        return new PostgresStateRepositoryAdapter(jdbcTemplate, transactionTemplate, objectMapper);
    }

    @Bean
    public ApplicationListener<ApplicationReadyEvent> stateRecoveryLogger(
            PostgresStateRepositoryAdapter repository,
            LifecycleService lifecycleService
    ) {
        return event -> {
            List<StrategyState> restored = repository.loadAllStates();
            long maxSeq = -1L;
            int totalCandles = 0;
            for (StrategyState s : restored) {
                totalCandles += s.getRecentCandles().size();
                if (s.getLastSequenceNumber() != null && s.getLastSequenceNumber() > maxSeq) {
                    maxSeq = s.getLastSequenceNumber();
                }
            }
            if (maxSeq >= 0L) {
                lifecycleService.recordCandleProcessed(maxSeq);
            }
            log.info("Startup state recovery from PostgreSQL completed: restoredInstruments={}, restoredWindowCandles={}, maxLastSequenceNumber={}",
                    restored.size(), totalCandles, maxSeq >= 0L ? maxSeq : "none");
        };
    }

    private static String sanitizeUrl(String url) {
        if (url == null) {
            return "";
        }
        int queryIdx = url.indexOf('?');
        return queryIdx >= 0 ? url.substring(0, queryIdx) : url;
    }
}
