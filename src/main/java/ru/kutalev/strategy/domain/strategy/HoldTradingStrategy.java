package ru.kutalev.strategy.domain.strategy;

import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.StrategyState;
import ru.kutalev.strategy.domain.model.TradingSignal;

import java.util.Map;
import java.util.UUID;

public class HoldTradingStrategy implements TradingStrategy {

    private static final String DEFAULT_REASON = "Учебная заглушка HOLD";
    private static final String DEGRADED_REASON = "Учебная заглушка HOLD (нарушен порядок свечей)";

    @Override
    public Recommendation evaluate(
            Candle candle,
            StrategyState state,
            DataQuality dataQuality,
            long processingTimeMs
    ) {
        String reason = dataQuality == DataQuality.DEGRADED ? DEGRADED_REASON : DEFAULT_REASON;
        return new Recommendation(
                UUID.randomUUID().toString(),
                candle.eventId(),
                candle.correlationId(),
                candle.eventId(),
                candle.runId(),
                candle.ticker(),
                candle.sequenceNumber(),
                TradingSignal.HOLD,
                0.0,
                0,
                dataQuality,
                reason,
                Math.max(0L, processingTimeMs),
                Map.of()
        );
    }
}
