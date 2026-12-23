package ru.kutalev.strategy.infrastructure.in.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import ru.kutalev.strategy.application.port.in.RegisterAccountUseCase;
import ru.kutalev.strategy.infrastructure.config.StrategyAppProperties;
import ru.kutalev.strategy.infrastructure.kafka.dto.EventEnvelopeDto;
import ru.kutalev.strategy.infrastructure.kafka.dto.RegistrationResultPayloadDto;
import ru.kutalev.strategy.infrastructure.kafka.mapper.EventContractMapper;
import ru.kutalev.strategy.infrastructure.kafka.mapper.InvalidEventContractException;
import ru.kutalev.strategy.infrastructure.out.kafka.KafkaHealthTracker;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class RegistrationResultKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(RegistrationResultKafkaListener.class);

    private final EventContractMapper contractMapper;
    private final RegisterAccountUseCase registerAccountUseCase;
    private final KafkaHealthTracker healthTracker;
    private final StrategyAppProperties properties;
    private final KafkaListenerEndpointRegistry listenerEndpointRegistry;

    public RegistrationResultKafkaListener(
            EventContractMapper contractMapper,
            RegisterAccountUseCase registerAccountUseCase,
            KafkaHealthTracker healthTracker,
            StrategyAppProperties properties,
            KafkaListenerEndpointRegistry listenerEndpointRegistry
    ) {
        this.contractMapper = contractMapper;
        this.registerAccountUseCase = registerAccountUseCase;
        this.healthTracker = healthTracker;
        this.properties = properties;
        this.listenerEndpointRegistry = listenerEndpointRegistry;
    }

    @KafkaListener(
            id = "registrationResultListener",
            topics = "${app.kafka.topics.registration-result:account.registration.result}",
            groupId = "${app.kafka.group-id}.answers",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onRegistrationResult(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        healthTracker.markUp();
        try {
            EventEnvelopeDto<RegistrationResultPayloadDto> envelope =
                    contractMapper.parseRegistrationResult(record.value());
            RegistrationResultPayloadDto payload = envelope.payload();
            boolean ownAccount = properties.getAccount().getAccountId().equals(payload.accountId())
                    || properties.getServiceName().equals(payload.serviceName());
            if (ownAccount) {
                log.info("Registration result received for our service: offset={}, causationId={}, correlationId={}, accountId={}, status={}, reason={}",
                        record.offset(), envelope.causationId(), envelope.correlationId(),
                        payload.accountId(), payload.status(), payload.reason());
            }
            registerAccountUseCase.handleRegistrationResult(
                    envelope.causationId(),
                    envelope.correlationId(),
                    payload.status(),
                    payload.reason()
            );
            if (registerAccountUseCase.isRegistered()) {
                startCandleListenerIfStopped();
            }
        } catch (InvalidEventContractException ex) {
            log.warn("Ignoring malformed registration result record: topic={}, partition={}, offset={}, reason={}",
                    record.topic(), record.partition(), record.offset(), ex.getMessage());
        } catch (Exception ex) {
            log.error("Unexpected error handling registration result: topic={}, partition={}, offset={}",
                    record.topic(), record.partition(), record.offset(), ex);
        } finally {
            acknowledgment.acknowledge();
        }
    }

    private void startCandleListenerIfStopped() {
        MessageListenerContainer container =
                listenerEndpointRegistry.getListenerContainer(CandleKafkaListener.LISTENER_ID);
        if (container != null && !container.isRunning()) {
            log.info("Starting {} container after confirmed account registration", CandleKafkaListener.LISTENER_ID);
            container.start();
        }
    }
}
