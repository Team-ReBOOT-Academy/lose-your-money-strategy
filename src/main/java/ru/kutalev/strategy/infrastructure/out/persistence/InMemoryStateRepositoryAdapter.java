package ru.kutalev.strategy.infrastructure.out.persistence;

import ru.kutalev.strategy.application.port.out.StateRepositoryPort;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.ExecutionResult;
import ru.kutalev.strategy.domain.model.InstrumentKey;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.StrategyState;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;

public class InMemoryStateRepositoryAdapter implements StateRepositoryPort {

    private static final int MAX_PROCESSED_EVENTS = 8192;

    private final Map<String, Recommendation> storedByEventId = Collections.synchronizedMap(
            new LinkedHashMap<>(256, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Recommendation> eldest) {
                    return size() > MAX_PROCESSED_EVENTS;
                }
            }
    );

    private final Set<String> publishedRecommendationIds = Collections.newSetFromMap(
            Collections.synchronizedMap(
                    new LinkedHashMap<String, Boolean>(256, 0.75f, false) {
                        @Override
                        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                            return size() > MAX_PROCESSED_EVENTS;
                        }
                    }
            )
    );

    private final Set<String> processedExecutionKeys = Collections.newSetFromMap(
            Collections.synchronizedMap(
                    new LinkedHashMap<String, Boolean>(256, 0.75f, false) {
                        @Override
                        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                            return size() > MAX_PROCESSED_EVENTS;
                        }
                    }
            )
    );

    private final Map<InstrumentKey, StrategyState> instrumentStates = new ConcurrentHashMap<>();

    @Override
    public boolean isEventProcessed(String eventId) {
        return storedByEventId.containsKey(eventId);
    }

    @Override
    public Optional<String> findRecommendationIdByEventId(String eventId) {
        Recommendation rec = storedByEventId.get(eventId);
        return rec == null ? Optional.empty() : Optional.of(rec.recommendationId());
    }

    @Override
    public void markEventProcessed(String eventId, String recommendationId) {
        publishedRecommendationIds.add(recommendationId);
    }

    @Override
    public boolean isExecutionResultProcessed(String eventId, String executionId) {
        if (eventId != null && processedExecutionKeys.contains("ev:" + eventId)) {
            return true;
        }
        return executionId != null && !executionId.isBlank() && processedExecutionKeys.contains("ex:" + executionId);
    }

    @Override
    public void markExecutionResultProcessed(ExecutionResult result, int resultingPositionLots) {
        processedExecutionKeys.add("ev:" + result.eventId());
        if (result.executionId() != null && !result.executionId().isBlank()) {
            processedExecutionKeys.add("ex:" + result.executionId());
        }
    }

    @Override
    public StrategyState getOrCreateState(InstrumentKey key) {
        return instrumentStates.computeIfAbsent(key, StrategyState::new);
    }

    @Override
    public void saveState(InstrumentKey key, StrategyState state) {
        instrumentStates.put(key, state);
    }

    @Override
    public synchronized StoredRecommendation processCandleAtomically(
            Candle candle,
            BiFunction<StrategyState, DataQuality, Recommendation> evaluator
    ) {
        Recommendation existing = storedByEventId.get(candle.eventId());
        if (existing != null) {
            boolean published = publishedRecommendationIds.contains(existing.recommendationId());
            return new StoredRecommendation(existing, published);
        }

        StrategyState state = getOrCreateState(candle.instrumentKey());
        DataQuality dataQuality = state.evaluateOrderAndAdvance(candle.sequenceNumber());
        Recommendation recommendation = evaluator.apply(state, dataQuality);
        saveState(candle.instrumentKey(), state);
        storedByEventId.put(candle.eventId(), recommendation);
        return new StoredRecommendation(recommendation, false);
    }

    @Override
    public void markRecommendationPublished(String recommendationId) {
        publishedRecommendationIds.add(recommendationId);
    }

    @Override
    public synchronized boolean recordExecutionResultAtomically(ExecutionResult result) {
        if (isExecutionResultProcessed(result.eventId(), result.executionId())) {
            return false;
        }
        StrategyState state = getOrCreateState(result.instrumentKey());
        boolean applied = false;
        if (result.hasPortfolioPosition()) {
            applied = state.applyExecutionResult(result.sequenceNumber(), result.portfolioPositionShares());
            if (applied) {
                saveState(result.instrumentKey(), state);
            }
        }
        markExecutionResultProcessed(result, state.getOpenPositionLots());
        return applied;
    }

    @Override
    public List<StrategyState> loadAllStates() {
        return List.copyOf(instrumentStates.values());
    }
}
