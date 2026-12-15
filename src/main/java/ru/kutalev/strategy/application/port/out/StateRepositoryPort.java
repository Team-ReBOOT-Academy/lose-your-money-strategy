package ru.kutalev.strategy.application.port.out;

import ru.kutalev.strategy.domain.model.InstrumentKey;
import ru.kutalev.strategy.domain.model.StrategyState;

import java.util.Optional;

public interface StateRepositoryPort {

    boolean isEventProcessed(String eventId);

    Optional<String> findRecommendationIdByEventId(String eventId);

    void markEventProcessed(String eventId, String recommendationId);

    StrategyState getOrCreateState(InstrumentKey key);

    void saveState(InstrumentKey key, StrategyState state);
}
