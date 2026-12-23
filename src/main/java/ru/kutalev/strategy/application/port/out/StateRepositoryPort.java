package ru.kutalev.strategy.application.port.out;

import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.ExecutionResult;
import ru.kutalev.strategy.domain.model.InstrumentKey;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.StrategyState;

import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;

public interface StateRepositoryPort {

    record StoredRecommendation(Recommendation recommendation, boolean alreadyPublished) {
    }

    boolean isEventProcessed(String eventId);

    Optional<String> findRecommendationIdByEventId(String eventId);

    void markEventProcessed(String eventId, String recommendationId);

    boolean isExecutionResultProcessed(String eventId, String executionId);

    void markExecutionResultProcessed(ExecutionResult result, int resultingPositionLots);

    StrategyState getOrCreateState(InstrumentKey key);

    void saveState(InstrumentKey key, StrategyState state);

    /**
     * Atomically records the incoming candle, evaluates/updates strategy state,
     * and persists the resulting recommendation with UNIQUE(sourceEventId) BEFORE Kafka publication.
     */
    StoredRecommendation processCandleAtomically(
            Candle candle,
            BiFunction<StrategyState, DataQuality, Recommendation> evaluator
    );

    void markRecommendationPublished(String recommendationId);

    /**
     * Atomically applies an execution result to strategy state and marks it processed.
     */
    boolean recordExecutionResultAtomically(ExecutionResult result);

    /**
     * Returns all persisted instrument states (used to verify/report startup recovery).
     */
    List<StrategyState> loadAllStates();
}
