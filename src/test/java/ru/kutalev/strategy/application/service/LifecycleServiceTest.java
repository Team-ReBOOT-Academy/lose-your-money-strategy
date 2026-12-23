package ru.kutalev.strategy.application.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.domain.model.RegistrationStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class LifecycleServiceTest {

    private MessagePublisherPort publisherPort;
    private LifecycleService lifecycleService;

    @BeforeEach
    void setUp() {
        publisherPort = mock(MessagePublisherPort.class);
        lifecycleService = new LifecycleService(publisherPort);
    }

    @Test
    void transitionsFromNotRegisteredToPendingToRegistered() {
        assertThat(lifecycleService.getRegistrationState().getStatus()).isEqualTo(RegistrationStatus.NOT_REGISTERED);
        assertThat(lifecycleService.isRegistered()).isFalse();

        lifecycleService.initiateRegistration();
        String requestId = lifecycleService.getRegistrationState().getPendingRequestEventId();

        assertThat(lifecycleService.getRegistrationState().getStatus()).isEqualTo(RegistrationStatus.PENDING);
        assertThat(requestId).isNotBlank();
        verify(publisherPort, times(1)).publishRegistrationRequest(requestId);

        lifecycleService.handleRegistrationResult(requestId, requestId, "REGISTERED", "Account service has been registered.");

        assertThat(lifecycleService.getRegistrationState().getStatus()).isEqualTo(RegistrationStatus.REGISTERED);
        assertThat(lifecycleService.isRegistered()).isTrue();
    }

    @Test
    void transitionsFromPendingToRejectedAndBlocksTrading() {
        lifecycleService.initiateRegistration();
        String requestId = lifecycleService.getRegistrationState().getPendingRequestEventId();

        lifecycleService.handleRegistrationResult(requestId, requestId, "REJECTED", "Invalid secretKey");

        assertThat(lifecycleService.getRegistrationState().getStatus()).isEqualTo(RegistrationStatus.REJECTED);
        assertThat(lifecycleService.getRegistrationState().getLastReason()).isEqualTo("Invalid secretKey");
        assertThat(lifecycleService.isRegistered()).isFalse();
    }

    @Test
    void ignoresForeignRegistrationResultWithNonMatchingIds() {
        lifecycleService.initiateRegistration();

        lifecycleService.handleRegistrationResult("other-causation", "other-correlation", "REGISTERED", "OK");

        assertThat(lifecycleService.getRegistrationState().getStatus()).isEqualTo(RegistrationStatus.PENDING);
        assertThat(lifecycleService.isRegistered()).isFalse();
    }

    @Test
    void publishesHeartbeatOnlyAfterRegistrationIsConfirmed() {
        // NOT_REGISTERED -> no heartbeat
        lifecycleService.sendHeartbeat();
        verify(publisherPort, never()).publishHeartbeat(any());

        // PENDING -> no heartbeat
        lifecycleService.initiateRegistration();
        lifecycleService.sendHeartbeat();
        verify(publisherPort, never()).publishHeartbeat(any());

        // REGISTERED -> heartbeat published
        String requestId = lifecycleService.getRegistrationState().getPendingRequestEventId();
        lifecycleService.handleRegistrationResult(requestId, requestId, "REGISTERED", "OK");
        lifecycleService.sendHeartbeat();
        verify(publisherPort, times(1)).publishHeartbeat(lifecycleService.getRegistrationState());
    }
}
