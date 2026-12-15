package ru.kutalev.strategy.application.port.in;

import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.Recommendation;

import java.util.Optional;

public interface ProcessCandleUseCase {

    Optional<Recommendation> process(Candle candle);
}
