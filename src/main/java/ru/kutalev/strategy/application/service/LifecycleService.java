package ru.kutalev.strategy.application.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.kutalev.strategy.application.port.in.RegisterAccountUseCase;
import ru.kutalev.strategy.application.port.in.SendHeartbeatUseCase;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.domain.model.RegistrationState;

import java.util.Objects;
import java.util.UUID;

public class LifecycleService implements RegisterAccountUseCase, SendHeartbeatUseCase {

    private static final Logger log = LoggerFactory.getLogger(LifecycleService.class);
    private static final String REGISTERED_STATUS = "REGISTERED";

    private final MessagePublisherPort messagePublisherPort;
    private final RegistrationState registrationState;

    public LifecycleService(MessagePublisherPort messagePublisherPort) {
        this(messagePublisherPort, new RegistrationState());
    }

    public LifecycleService(MessagePublisherPort messagePublisherPort, RegistrationState registrationState) {
        this.messagePublisherPort = Objects.requireNonNull(messagePublisherPort, "messagePublisherPort must not be null");
        this.registrationState = Objects.requireNonNull(registrationState, "registrationState must not be null");
    }

    @Override
    public void initiateRegistration() {
        String requestEventId = UUID.randomUUID().toString();
        registrationState.markPending(requestEventId);
        log.info("Sending account registration request: requestEventId={}, instanceId={}",
                requestEventId, registrationState.getInstanceId());
        messagePublisherPort.publishRegistrationRequest(requestEventId);
    }

    @Override
    public void handleRegistrationResult(String causationId, String correlationId, String status, String reason) {
        if (!registrationState.matchesRequest(causationId) && !registrationState.matchesRequest(correlationId)) {
            log.debug("Ignoring registration result for another request: causationId={}, correlationId={}",
                    causationId, correlationId);
            return;
        }
        if (REGISTERED_STATUS.equalsIgnoreCase(status)) {
            registrationState.markRegistered(reason);
            log.info("Account registration confirmed: status={}, reason={}, instanceId={}",
                    status, reason, registrationState.getInstanceId());
        } else {
            String safeReason = (reason == null || reason.isBlank()) ? "Registration rejected by platform" : reason;
            registrationState.markRejected(safeReason);
            log.error("Account registration REJECTED; recommendations will NOT be published: status={}, reason={}",
                    status, safeReason);
        }
    }

    @Override
    public boolean isRegistered() {
        return registrationState.canPublishRecommendations();
    }

    @Override
    public RegistrationState getRegistrationState() {
        return registrationState;
    }

    @Override
    public void sendHeartbeat() {
        if (!registrationState.canPublishRecommendations()) {
            log.debug("Skipping heartbeat because service is not registered yet: currentStatus={}",
                    registrationState.getStatus());
            return;
        }
        messagePublisherPort.publishHeartbeat(registrationState);
    }

    public void recordCandleProcessed(long sequenceNumber) {
        registrationState.recordCandleProcessed(sequenceNumber);
    }

    public void recordRecommendationPublished() {
        registrationState.recordRecommendationPublished();
    }
}
