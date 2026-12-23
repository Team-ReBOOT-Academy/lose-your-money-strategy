package ru.kutalev.strategy.infrastructure.in.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.application.service.LifecycleService;
import ru.kutalev.strategy.infrastructure.config.StrategyAppProperties;
import ru.kutalev.strategy.infrastructure.kafka.mapper.EventContractMapper;
import ru.kutalev.strategy.infrastructure.out.kafka.KafkaHealthTracker;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RegistrationResultKafkaListenerTest {

    private LifecycleService lifecycleService;
    private KafkaListenerEndpointRegistry registry;
    private MessageListenerContainer candleContainer;
    private Acknowledgment acknowledgment;
    private RegistrationResultKafkaListener listener;

    @BeforeEach
    void setUp() {
        MessagePublisherPort publisher = mock(MessagePublisherPort.class);
        lifecycleService = new LifecycleService(publisher);
        StrategyAppProperties properties = new StrategyAppProperties();
        properties.setServiceName("lose-your-money-strategy");
        properties.getAccount().setAccountId("Gelfgat-m");

        registry = mock(KafkaListenerEndpointRegistry.class);
        candleContainer = mock(MessageListenerContainer.class);
        when(registry.getListenerContainer(CandleKafkaListener.LISTENER_ID)).thenReturn(candleContainer);
        when(candleContainer.isRunning()).thenReturn(false);

        acknowledgment = mock(Acknowledgment.class);
        listener = new RegistrationResultKafkaListener(
                new EventContractMapper(JsonMapper.builder().build()),
                lifecycleService,
                new KafkaHealthTracker(true),
                properties,
                registry
        );
    }

    @Test
    void startsCandleListenerContainerOnlyAfterConfirmedRegistration() {
        lifecycleService.initiateRegistration();
        String reqId = lifecycleService.getRegistrationState().getPendingRequestEventId();

        listener.onRegistrationResult(registrationRecord(reqId, "REGISTERED", "Account service has been registered."), acknowledgment);

        assertThat(lifecycleService.isRegistered()).isTrue();
        verify(candleContainer).start();
        verify(acknowledgment).acknowledge();
    }

    @Test
    void keepsCandleListenerStoppedWhenRegistrationRejected() {
        lifecycleService.initiateRegistration();
        String reqId = lifecycleService.getRegistrationState().getPendingRequestEventId();

        listener.onRegistrationResult(registrationRecord(reqId, "REJECTED", "Invalid secretKey"), acknowledgment);

        assertThat(lifecycleService.isRegistered()).isFalse();
        verify(candleContainer, never()).start();
        verify(acknowledgment).acknowledge();
    }

    @Test
    void ignoresOtherStudentRegistrationAndDoesNotStartCandleListener() {
        lifecycleService.initiateRegistration();

        listener.onRegistrationResult(registrationRecord("some-other-student-req-id", "REGISTERED", "OK"), acknowledgment);

        assertThat(lifecycleService.isRegistered()).isFalse();
        verify(candleContainer, never()).start();
        verify(acknowledgment).acknowledge();
    }

    private static ConsumerRecord<String, String> registrationRecord(String causationId, String status, String reason) {
        String json = """
                {
                  "eventId": "reg-res-1",
                  "eventType": "account.registration.result",
                  "schemaVersion": "1.0",
                  "occurredAt": "2026-12-23T13:00:00Z",
                  "correlationId": "%s",
                  "causationId": "%s",
                  "producer": "teacher-trading-platform",
                  "payload": {
                    "secretKey": "masked",
                    "accountId": "Gelfgat-m",
                    "groupId": "МПБ-401",
                    "strategyId": "bollinger-bands-gelfgat",
                    "serviceName": "lose-your-money-strategy",
                    "status": "%s",
                    "reason": "%s"
                  }
                }
                """.formatted(causationId, causationId, status, reason);
        return new ConsumerRecord<>("account.registration.result", 0, 1L, "lose-your-money-strategy", json);
    }
}
