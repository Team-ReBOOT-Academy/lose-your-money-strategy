package ru.kutalev.strategy.domain.strategy;

import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.DataQuality;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.StrategyState;

public interface TradingStrategy {

    Recommendation evaluate(
            Candle candle,
            StrategyState state,
            DataQuality dataQuality,
            long processingTimeMs
    );
}
