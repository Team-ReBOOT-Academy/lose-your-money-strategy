package ru.kutalev.strategy.infrastructure.in.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import ru.kutalev.strategy.application.port.in.ProcessCandleUseCase;
import ru.kutalev.strategy.application.port.in.RegisterAccountUseCase;
import ru.kutalev.strategy.domain.model.ComponentState;
import ru.kutalev.strategy.domain.model.RegistrationState;
import ru.kutalev.strategy.infrastructure.kafka.mapper.EventContractMapper;
import ru.kutalev.strategy.infrastructure.out.kafka.KafkaHealthTracker;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CandleKafkaListenerTest {

    private EventContractMapper mapper;
    private ProcessCandleUseCase processCandleUseCase;
    private RegisterAccountUseCase registerAccountUseCase;
    private RegistrationState registrationState;
    private KafkaHealthTracker healthTracker;
    private Acknowledgment acknowledgment;
    private CandleKafkaListener listener;

    @BeforeEach
    void setUp() {
        mapper = new EventContractMapper(JsonMapper.builder().build());
        processCandleUseCase = mock(ProcessCandleUseCase.class);
        registerAccountUseCase = mock(RegisterAccountUseCase.class);
        registrationState = new RegistrationState();
        when(registerAccountUseCase.getRegistrationState()).thenReturn(registrationState);

        healthTracker = new KafkaHealthTracker(true);
        acknowledgment = mock(Acknowledgment.class);
        listener = new CandleKafkaListener(mapper, processCandleUseCase, registerAccountUseCase, healthTracker);
    }

    @Test
    void listenerHasAutoStartupDisabledUntilRegistrationCompletes() throws NoSuchMethodException {
        Method method = CandleKafkaListener.class.getMethod(
                "onCandleMessage", ConsumerRecord.class, Acknowledgment.class);
        KafkaListener annotation = method.getAnnotation(KafkaListener.class);

        assertThat(annotation).isNotNull();
        assertThat(annotation.id()).isEqualTo(CandleKafkaListener.LISTENER_ID);
        assertThat(annotation.autoStartup()).isEqualTo("false");
    }

    @Test
    void doesNotCommitOffsetAndNacksWhenRegistrationIsPendingOrNotStarted() throws IOException {
        registrationState.markPending("req-1");
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "market.candle.internal", 0, 10L, "SBER", loadSampleCandle());

        listener.onCandleMessage(record, acknowledgment);

        verify(processCandleUseCase, never()).process(any());
        verify(acknowledgment, never()).acknowledge();
        verify(acknowledgment).nack(any(Duration.class));
        assertThat(healthTracker.checkBrokerHealth().orElseThrow().status()).isEqualTo(ComponentState.UP);
    }

    @Test
    void blocksProcessingWhenRegistrationWasRejected() throws IOException {
        registrationState.markPending("req-1");
        registrationState.markRejected("Invalid secretKey");
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "market.candle.internal", 0, 11L, "SBER", loadSampleCandle());

        listener.onCandleMessage(record, acknowledgment);

        verify(processCandleUseCase, never()).process(any());
        verify(acknowledgment).acknowledge();
    }

    @Test
    void skipsMalformedJsonWithoutThrowingAndAcknowledgesRecord() {
        registrationState.markPending("req-1");
        registrationState.markRegistered("Registered");
        ConsumerRecord<String, String> broken = new ConsumerRecord<>(
                "market.candle.internal", 0, 12L, "SBER", "{broken-json");

        listener.onCandleMessage(broken, acknowledgment);

        verify(processCandleUseCase, never()).process(any());
        verify(acknowledgment).acknowledge();
        assertThat(healthTracker.checkBrokerHealth().orElseThrow().status()).isEqualTo(ComponentState.UP);
    }

    @Test
    void processesValidCandleAndAcknowledgesWhenRegistered() throws IOException {
        registrationState.markPending("req-1");
        registrationState.markRegistered("Registered");
        ConsumerRecord<String, String> valid = new ConsumerRecord<>(
                "market.candle.internal", 0, 13L, "SBER", loadSampleCandle());

        listener.onCandleMessage(valid, acknowledgment);

        verify(processCandleUseCase).process(any());
        verify(acknowledgment).acknowledge();
    }

    @Test
    void rethrowsAndDoesNotAcknowledgeWhenProcessingFails() throws IOException {
        registrationState.markPending("req-1");
        registrationState.markRegistered("Registered");
        doThrow(new IllegalStateException("Kafka publish failed"))
                .when(processCandleUseCase).process(any());
        ConsumerRecord<String, String> valid = new ConsumerRecord<>(
                "market.candle.internal", 0, 14L, "SBER", loadSampleCandle());

        assertThatThrownBy(() -> listener.onCandleMessage(valid, acknowledgment))
                .isInstanceOf(IllegalStateException.class);

        verify(acknowledgment, never()).acknowledge();
    }

    private String loadSampleCandle() throws IOException {
        try (InputStream in = getClass().getResourceAsStream("/fixtures/candle-closed-sample.json")) {
            if (in == null) {
                throw new IllegalStateException("Fixture not found");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
