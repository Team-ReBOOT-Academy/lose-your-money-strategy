package ru.kutalev.strategy.application.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.kutalev.strategy.application.port.in.HandleExecutionResultUseCase;
import ru.kutalev.strategy.application.port.in.ProcessCandleUseCase;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.application.port.out.StateRepositoryPort;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.ExecutionResult;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.StrategyState;
import ru.kutalev.strategy.domain.strategy.TradingStrategy;

import java.util.Objects;
import java.util.Optional;

public class CandleProcessingService implements ProcessCandleUseCase, HandleExecutionResultUseCase {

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

        log.info("Candle received: eventId={}, correlationId={}, runId={}, ticker={}, seq={}, close={}, date={}, phase={}",
                candle.eventId(), candle.correlationId(), candle.runId(),
                candle.ticker(), candle.sequenceNumber(), candle.close(),
                candle.tradingDate(), candle.sessionPhase());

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

        long processingTimeMs = Math.max(0L, (System.nanoTime() - startedNanos) / 1_000_000L);
        Recommendation recommendation = tradingStrategy.evaluate(candle, state, dataQuality, processingTimeMs);
        stateRepositoryPort.saveState(candle.instrumentKey(), state);

        messagePublisherPort.publishRecommendation(recommendation);
        stateRepositoryPort.markEventProcessed(candle.eventId(), recommendation.recommendationId());
        lifecycleService.recordCandleProcessed(candle.sequenceNumber());
        lifecycleService.recordRecommendationPublished();

        log.info("Recommendation published: recommendationId={}, sourceEventId={}, correlationId={}, runId={}, ticker={}, seq={}, signal={}, confidence={}, qty={}, dataQuality={}, processingTimeMs={}",
                recommendation.recommendationId(), recommendation.sourceEventId(), recommendation.correlationId(),
                recommendation.runId(), recommendation.ticker(), recommendation.sequenceNumber(),
                recommendation.signal(), recommendation.confidence(), recommendation.suggestedQuantity(),
                recommendation.dataQuality(), recommendation.processingTimeMs());

        return Optional.of(recommendation);
    }

    @Override
    public boolean handle(ExecutionResult result) {
        Objects.requireNonNull(result, "result must not be null");

        if (stateRepositoryPort.isExecutionResultProcessed(result.eventId(), result.executionId())) {
            log.debug("Duplicate execution result skipped: eventId={}, executionId={}, ticker={}, seq={}",
                    result.eventId(), result.executionId(), result.ticker(), result.sequenceNumber());
            return false;
        }

        StrategyState state = stateRepositoryPort.getOrCreateState(result.instrumentKey());
        boolean applied = false;
        if (result.hasPortfolioPosition()) {
            applied = state.applyExecutionResult(result.sequenceNumber(), result.portfolioPositionShares());
            if (applied) {
                stateRepositoryPort.saveState(result.instrumentKey(), state);
                log.info("Synced position from platform execution result: runId={}, ticker={}, seq={}, status={}, portfolioShares={}, openPositionLots={}",
                        result.runId(), result.ticker(), result.sequenceNumber(),
                        result.executionStatus(), result.portfolioPositionShares(), state.getOpenPositionLots());
            } else {
                log.warn("Ignored stale execution result: runId={}, ticker={}, seq={}, lastAppliedSeq={}",
                        result.runId(), result.ticker(), result.sequenceNumber(),
                        state.getLastExecutionSequenceNumber());
            }
        }

        stateRepositoryPort.markExecutionResultProcessed(result, state.getOpenPositionLots());
        return applied;
    }
}
