package ru.kutalev.strategy.application.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.kutalev.strategy.application.port.in.ProcessCandleUseCase;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.application.port.out.StateRepositoryPort;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.StrategyState;
import ru.kutalev.strategy.domain.strategy.TradingStrategy;

import java.util.Objects;
import java.util.Optional;

public class CandleProcessingService implements ProcessCandleUseCase {

    private static final Logger log = LoggerFactory.getLogger(CandleProcessingService.class);

    private final TradingStrategy tradingStrategy;
    private final StateRepositoryPort stateRepositoryPort;
    private final MessagePublisherPort messagePublisherPort;
    private final LifecycleService lifecycleService;

    public CandleProcessingService(
            TradingStrategy tradingStrategy,
            StateRepositoryPort stateRepositoryPort,
            MessagePublisherPort messagePublisherPort,
            LifecycleService lifecycleService
    ) {
        this.tradingStrategy = Objects.requireNonNull(tradingStrategy, "tradingStrategy must not be null");
        this.stateRepositoryPort = Objects.requireNonNull(stateRepositoryPort, "stateRepositoryPort must not be null");
        this.messagePublisherPort = Objects.requireNonNull(messagePublisherPort, "messagePublisherPort must not be null");
        this.lifecycleService = Objects.requireNonNull(lifecycleService, "lifecycleService must not be null");
    }

    @Override
    public Optional<Recommendation> process(Candle candle) {
        Objects.requireNonNull(candle, "candle must not be null");

        log.info("Candle received: eventId={}, correlationId={}, runId={}, ticker={}, seq={}, close={}",
                candle.eventId(), candle.correlationId(), candle.runId(),
                candle.ticker(), candle.sequenceNumber(), candle.close());

        if (!lifecycleService.isRegistered()) {
            log.warn("Skipping recommendation publication because account is not registered: status={}, eventId={}, ticker={}, seq={}",
                    lifecycleService.getRegistrationState().getStatus(),
                    candle.eventId(), candle.ticker(), candle.sequenceNumber());
            return Optional.empty();
        }

        if (stateRepositoryPort.isEventProcessed(candle.eventId())) {
            log.info("Duplicate candle event skipped (idempotency): eventId={}, ticker={}, seq={}",
                    candle.eventId(), candle.ticker(), candle.sequenceNumber());
            return Optional.empty();
        }

        long startedNanos = System.nanoTime();
        StrategyState state = stateRepositoryPort.getOrCreateState(candle.instrumentKey());
        DataQuality dataQuality = state.evaluateOrderAndAdvance(candle.sequenceNumber());
        stateRepositoryPort.saveState(candle.instrumentKey(), state);

        long processingTimeMs = Math.max(0L, (System.nanoTime() - startedNanos) / 1_000_000L);
        Recommendation recommendation = tradingStrategy.evaluate(candle, state, dataQuality, processingTimeMs);

        messagePublisherPort.publishRecommendation(recommendation);
        stateRepositoryPort.markEventProcessed(candle.eventId(), recommendation.recommendationId());
        lifecycleService.recordCandleProcessed(candle.sequenceNumber());
        lifecycleService.recordRecommendationPublished();

        log.info("Recommendation published: recommendationId={}, sourceEventId={}, correlationId={}, runId={}, ticker={}, seq={}, signal={}, dataQuality={}, processingTimeMs={}",
                recommendation.recommendationId(), recommendation.sourceEventId(), recommendation.correlationId(),
                recommendation.runId(), recommendation.ticker(), recommendation.sequenceNumber(),
                recommendation.signal(), recommendation.dataQuality(), recommendation.processingTimeMs());

        return Optional.of(recommendation);
    }
}
