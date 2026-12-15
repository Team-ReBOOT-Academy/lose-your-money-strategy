package ru.kutalev.strategy.infrastructure.in.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import ru.kutalev.strategy.application.port.in.ProcessCandleUseCase;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.infrastructure.kafka.mapper.EventContractMapper;
import ru.kutalev.strategy.infrastructure.kafka.mapper.InvalidEventContractException;
import ru.kutalev.strategy.infrastructure.out.kafka.KafkaHealthTracker;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class CandleKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(CandleKafkaListener.class);

    private final EventContractMapper contractMapper;
    private final ProcessCandleUseCase processCandleUseCase;
    private final KafkaHealthTracker healthTracker;

    public CandleKafkaListener(
            EventContractMapper contractMapper,
            ProcessCandleUseCase processCandleUseCase,
            KafkaHealthTracker healthTracker
    ) {
        this.contractMapper = contractMapper;
        this.processCandleUseCase = processCandleUseCase;
        this.healthTracker = healthTracker;
    }

    @KafkaListener(
            id = "candleListener",
            topics = "${app.kafka.topics.candles}",
            groupId = "${app.kafka.group-id}.candles",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onCandleMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        healthTracker.markUp();
        Candle candle;
        try {
            candle = contractMapper.parseAndValidateCandle(record.value());
        } catch (InvalidEventContractException ex) {
            log.warn("Invalid candle message skipped without stopping consumer: topic={}, partition={}, offset={}, reason={}",
                    record.topic(), record.partition(), record.offset(), ex.getMessage());
            acknowledgment.acknowledge();
            return;
        }

        try {
            processCandleUseCase.process(candle);
            acknowledgment.acknowledge();
        } catch (Exception ex) {
            log.error("Failed to process candle (offset NOT committed): eventId={}, ticker={}, seq={}, reason={}",
                    candle.eventId(), candle.ticker(), candle.sequenceNumber(), ex.getMessage());
            throw ex;
        }
    }
}
