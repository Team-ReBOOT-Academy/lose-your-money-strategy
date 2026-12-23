package ru.kutalev.strategy.infrastructure.out.persistence;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import ru.kutalev.strategy.application.port.out.DbHealthPort;
import ru.kutalev.strategy.application.port.out.StateRepositoryPort;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.CandleSnapshot;
import ru.kutalev.strategy.domain.model.ComponentStatus;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.ExecutionResult;
import ru.kutalev.strategy.domain.model.InstrumentKey;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.StrategyState;
import ru.kutalev.strategy.domain.model.TradingSignal;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;

public class PostgresStateRepositoryAdapter implements StateRepositoryPort, DbHealthPort {

    private static final Logger log = LoggerFactory.getLogger(PostgresStateRepositoryAdapter.class);
    private static final String STATUS_PENDING = "PENDING";
    private static final String STATUS_PUBLISHED = "PUBLISHED";

    private static final TypeReference<List<StoredCandleSnapshot>> SNAPSHOT_LIST_TYPE = new TypeReference<>() {};
    private static final TypeReference<Map<String, Object>> METADATA_MAP_TYPE = new TypeReference<>() {};

    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;

    public PostgresStateRepositoryAdapter(
            JdbcTemplate jdbcTemplate,
            TransactionTemplate transactionTemplate,
            ObjectMapper objectMapper
    ) {
        this.jdbcTemplate = Objects.requireNonNull(jdbcTemplate, "jdbcTemplate must not be null");
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate, "transactionTemplate must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    @Override
    public Optional<ComponentStatus> checkDatabaseHealth() {
        try {
            Integer result = jdbcTemplate.queryForObject("SELECT 1", Integer.class);
            if (result != null && result == 1) {
                return Optional.of(ComponentStatus.up());
            }
            return Optional.of(ComponentStatus.down("Unexpected database health check result"));
        } catch (Exception ex) {
            log.warn("Database health check failed: {}", ex.getMessage());
            return Optional.of(ComponentStatus.down("Database unavailable"));
        }
    }

    @Override
    public boolean isEventProcessed(String eventId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(1) FROM incoming_candles WHERE event_id = ?",
                Integer.class,
                eventId
        );
        return count != null && count > 0;
    }

    @Override
    public Optional<String> findRecommendationIdByEventId(String eventId) {
        List<String> ids = jdbcTemplate.query(
                "SELECT recommendation_id FROM recommendations WHERE source_event_id = ?",
                (rs, rowNum) -> rs.getString("recommendation_id"),
                eventId
        );
        return ids.isEmpty() ? Optional.empty() : Optional.of(ids.get(0));
    }

    @Override
    public void markEventProcessed(String eventId, String recommendationId) {
        markRecommendationPublished(recommendationId);
    }

    @Override
    public boolean isExecutionResultProcessed(String eventId, String executionId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(1) FROM processed_execution_results WHERE execution_event_id = ? OR execution_id = ?",
                Integer.class,
                eventId,
                executionId
        );
        return count != null && count > 0;
    }

    @Override
    public void markExecutionResultProcessed(ExecutionResult result, int resultingPositionLots) {
        jdbcTemplate.update(
                """
                INSERT INTO processed_execution_results
                    (execution_event_id, execution_id, recommendation_id, run_id, ticker, sequence_number, execution_status, position_lots)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                result.eventId(),
                result.executionId(),
                result.recommendationId(),
                result.runId(),
                result.ticker(),
                result.sequenceNumber(),
                result.executionStatus(),
                resultingPositionLots
        );
    }

    @Override
    public StrategyState getOrCreateState(InstrumentKey key) {
        List<StrategyState> states = jdbcTemplate.query(
                """
                SELECT run_id, ticker, current_trading_date, last_sequence_number,
                       last_known_lot_size, open_position_lots, last_execution_seq, window_candles_json
                FROM strategy_states
                WHERE run_id = ? AND ticker = ?
                """,
                this::mapStrategyState,
                key.runId(),
                key.ticker()
        );
        return states.isEmpty() ? new StrategyState(key) : states.get(0);
    }

    @Override
    public void saveState(InstrumentKey key, StrategyState state) {
        upsertStrategyState(state);
    }

    @Override
    public StoredRecommendation processCandleAtomically(
            Candle candle,
            BiFunction<StrategyState, DataQuality, Recommendation> evaluator
    ) {
        try {
            return Objects.requireNonNull(transactionTemplate.execute(status -> {
                Optional<StoredRecommendation> existing = findStoredRecommendation(candle.eventId());
                if (existing.isPresent()) {
                    return existing.get();
                }

                StrategyState state = getOrCreateState(candle.instrumentKey());
                DataQuality dataQuality = state.evaluateOrderAndAdvance(candle.sequenceNumber());
                Recommendation recommendation = evaluator.apply(state, dataQuality);

                insertIncomingCandle(candle);
                upsertStrategyState(state);
                insertRecommendation(recommendation);

                return new StoredRecommendation(recommendation, false);
            }));
        } catch (DuplicateKeyException ex) {
            return findStoredRecommendation(candle.eventId())
                    .orElseThrow(() -> ex);
        }
    }

    @Override
    public void markRecommendationPublished(String recommendationId) {
        jdbcTemplate.update(
                "UPDATE recommendations SET publish_status = ? WHERE recommendation_id = ?",
                STATUS_PUBLISHED,
                recommendationId
        );
    }

    @Override
    public boolean recordExecutionResultAtomically(ExecutionResult result) {
        Boolean applied = transactionTemplate.execute(status -> {
            if (isExecutionResultProcessed(result.eventId(), result.executionId())) {
                return false;
            }
            StrategyState state = getOrCreateState(result.instrumentKey());
            boolean updated = false;
            if (result.hasPortfolioPosition()) {
                updated = state.applyExecutionResult(result.sequenceNumber(), result.portfolioPositionShares());
                if (updated) {
                    upsertStrategyState(state);
                }
            }
            markExecutionResultProcessed(result, state.getOpenPositionLots());
            return updated;
        });
        return Boolean.TRUE.equals(applied);
    }

    @Override
    public List<StrategyState> loadAllStates() {
        return jdbcTemplate.query(
                """
                SELECT run_id, ticker, current_trading_date, last_sequence_number,
                       last_known_lot_size, open_position_lots, last_execution_seq, window_candles_json
                FROM strategy_states
                ORDER BY run_id, ticker
                """,
                this::mapStrategyState
        );
    }

    public Optional<StoredRecommendation> findStoredRecommendation(String sourceEventId) {
        List<StoredRecommendation> rows = jdbcTemplate.query(
                """
                SELECT recommendation_id, source_event_id, correlation_id, causation_id,
                       run_id, ticker, sequence_number, signal, confidence, suggested_quantity,
                       data_quality, reason, processing_time_ms, metadata_json, publish_status
                FROM recommendations
                WHERE source_event_id = ?
                """,
                (rs, rowNum) -> {
                    Map<String, Object> metadata = deserializeMetadata(rs.getString("metadata_json"));
                    Recommendation rec = new Recommendation(
                            rs.getString("recommendation_id"),
                            rs.getString("source_event_id"),
                            rs.getString("correlation_id"),
                            rs.getString("causation_id"),
                            rs.getString("run_id"),
                            rs.getString("ticker"),
                            rs.getLong("sequence_number"),
                            TradingSignal.valueOf(rs.getString("signal")),
                            rs.getDouble("confidence"),
                            rs.getInt("suggested_quantity"),
                            DataQuality.valueOf(rs.getString("data_quality")),
                            rs.getString("reason"),
                            rs.getLong("processing_time_ms"),
                            metadata
                    );
                    boolean published = STATUS_PUBLISHED.equalsIgnoreCase(rs.getString("publish_status"));
                    return new StoredRecommendation(rec, published);
                },
                sourceEventId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    private void insertIncomingCandle(Candle candle) {
        jdbcTemplate.update(
                """
                INSERT INTO incoming_candles
                    (event_id, correlation_id, run_id, ticker, lot_size, timeframe, sequence_number,
                     candle_time, trading_date, session_phase, open_price, high_price, low_price, close_price, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                candle.eventId(),
                candle.correlationId(),
                candle.runId(),
                candle.ticker(),
                candle.lotSize(),
                candle.timeframe(),
                candle.sequenceNumber(),
                Timestamp.from(candle.candleTime()),
                candle.tradingDate() != null ? Date.valueOf(candle.tradingDate()) : null,
                candle.sessionPhase(),
                candle.open(),
                candle.high(),
                candle.low(),
                candle.close(),
                candle.volume()
        );
    }

    private void insertRecommendation(Recommendation rec) {
        String metadataJson = objectMapper.writeValueAsString(rec.metadata());
        jdbcTemplate.update(
                """
                INSERT INTO recommendations
                    (recommendation_id, source_event_id, correlation_id, causation_id, run_id, ticker,
                     sequence_number, signal, confidence, suggested_quantity, data_quality, reason,
                     processing_time_ms, metadata_json, publish_status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rec.recommendationId(),
                rec.sourceEventId(),
                rec.correlationId(),
                rec.causationId(),
                rec.runId(),
                rec.ticker(),
                rec.sequenceNumber(),
                rec.signal().name(),
                rec.confidence(),
                rec.suggestedQuantity(),
                rec.dataQuality().name(),
                rec.reason(),
                rec.processingTimeMs(),
                metadataJson,
                STATUS_PENDING
        );
    }

    private void upsertStrategyState(StrategyState state) {
        String windowJson = serializeSnapshots(state.getRecentCandles());
        Date tradingDate = state.getCurrentTradingDate() != null
                ? Date.valueOf(state.getCurrentTradingDate())
                : null;
        int updated = jdbcTemplate.update(
                """
                UPDATE strategy_states
                SET current_trading_date = ?,
                    last_sequence_number = ?,
                    last_known_lot_size = ?,
                    open_position_lots = ?,
                    last_execution_seq = ?,
                    window_candles_json = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE run_id = ? AND ticker = ?
                """,
                tradingDate,
                state.getLastSequenceNumber(),
                state.getLastKnownLotSize(),
                state.getOpenPositionLots(),
                state.getLastExecutionSequenceNumber(),
                windowJson,
                state.getKey().runId(),
                state.getKey().ticker()
        );
        if (updated == 0) {
            jdbcTemplate.update(
                    """
                    INSERT INTO strategy_states
                        (run_id, ticker, current_trading_date, last_sequence_number,
                         last_known_lot_size, open_position_lots, last_execution_seq, window_candles_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    state.getKey().runId(),
                    state.getKey().ticker(),
                    tradingDate,
                    state.getLastSequenceNumber(),
                    state.getLastKnownLotSize(),
                    state.getOpenPositionLots(),
                    state.getLastExecutionSequenceNumber(),
                    windowJson
            );
        }
    }

    private StrategyState mapStrategyState(ResultSet rs, int rowNum) throws SQLException {
        InstrumentKey key = new InstrumentKey(rs.getString("run_id"), rs.getString("ticker"));
        Date sqlDate = rs.getDate("current_trading_date");
        LocalDate tradingDate = sqlDate != null ? sqlDate.toLocalDate() : null;
        long rawLastSeq = rs.getLong("last_sequence_number");
        Long lastSeq = rs.wasNull() ? null : rawLastSeq;
        int lotSize = rs.getInt("last_known_lot_size");
        int openPosition = rs.getInt("open_position_lots");
        long rawLastExecSeq = rs.getLong("last_execution_seq");
        Long lastExecSeq = rs.wasNull() ? null : rawLastExecSeq;
        List<CandleSnapshot> snapshots = deserializeSnapshots(rs.getString("window_candles_json"));
        return new StrategyState(key, lastSeq, tradingDate, lotSize, openPosition, lastExecSeq, snapshots);
    }

    private String serializeSnapshots(List<CandleSnapshot> snapshots) {
        List<StoredCandleSnapshot> stored = new ArrayList<>(snapshots.size());
        for (CandleSnapshot s : snapshots) {
            stored.add(new StoredCandleSnapshot(
                    s.sequenceNumber(),
                    s.candleTime().toString(),
                    s.tradingDate().toString(),
                    s.open().toPlainString(),
                    s.high().toPlainString(),
                    s.low().toPlainString(),
                    s.close().toPlainString(),
                    s.volume()
            ));
        }
        return objectMapper.writeValueAsString(stored);
    }

    private List<CandleSnapshot> deserializeSnapshots(String json) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        List<StoredCandleSnapshot> stored = objectMapper.readValue(json, SNAPSHOT_LIST_TYPE);
        List<CandleSnapshot> result = new ArrayList<>(stored.size());
        for (StoredCandleSnapshot s : stored) {
            result.add(new CandleSnapshot(
                    s.sequenceNumber(),
                    Instant.parse(s.candleTime()),
                    LocalDate.parse(s.tradingDate()),
                    new BigDecimal(s.open()),
                    new BigDecimal(s.high()),
                    new BigDecimal(s.low()),
                    new BigDecimal(s.close()),
                    s.volume()
            ));
        }
        return result;
    }

    private Map<String, Object> deserializeMetadata(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        return objectMapper.readValue(json, METADATA_MAP_TYPE);
    }

    private record StoredCandleSnapshot(
            long sequenceNumber,
            String candleTime,
            String tradingDate,
            String open,
            String high,
            String low,
            String close,
            long volume
    ) {
    }
}
