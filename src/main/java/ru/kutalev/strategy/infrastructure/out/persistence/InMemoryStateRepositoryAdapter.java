package ru.kutalev.strategy.infrastructure.out.persistence;

import ru.kutalev.strategy.application.port.out.StateRepositoryPort;
import ru.kutalev.strategy.domain.model.ExecutionResult;
import ru.kutalev.strategy.domain.model.InstrumentKey;
import ru.kutalev.strategy.domain.model.StrategyState;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class InMemoryStateRepositoryAdapter implements StateRepositoryPort {

    private static final int MAX_PROCESSED_EVENTS = 8192;

    private final Map<String, String> processedEvents = Collections.synchronizedMap(
            new LinkedHashMap<>(256, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, String> eldest) {
                    return size() > MAX_PROCESSED_EVENTS;
                }
            }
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
        return processedEvents.containsKey(eventId);
    }

    @Override
    public Optional<String> findRecommendationIdByEventId(String eventId) {
        return Optional.ofNullable(processedEvents.get(eventId));
    }

    @Override
    public void markEventProcessed(String eventId, String recommendationId) {
        processedEvents.put(eventId, recommendationId);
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
}
