package ru.kutalev.strategy.application.port.in;

import ru.kutalev.strategy.domain.model.RegistrationState;

public interface RegisterAccountUseCase {

    void initiateRegistration();

    void handleRegistrationResult(String causationId, String correlationId, String status, String reason);

    default void handleRegistrationResult(String causationId, String status, String reason) {
        handleRegistrationResult(causationId, null, status, reason);
    }

    boolean isRegistered();

    RegistrationState getRegistrationState();
}
