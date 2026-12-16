package ru.kutalev.strategy.application.port.in;

import ru.kutalev.strategy.domain.model.ExecutionResult;

public interface HandleExecutionResultUseCase {

    boolean handle(ExecutionResult result);
}
