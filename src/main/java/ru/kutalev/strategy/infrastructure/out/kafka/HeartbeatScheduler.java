package ru.kutalev.strategy.infrastructure.out.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.kutalev.strategy.application.port.in.SendHeartbeatUseCase;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class HeartbeatScheduler {

    private static final Logger log = LoggerFactory.getLogger(HeartbeatScheduler.class);

    private final SendHeartbeatUseCase sendHeartbeatUseCase;

    public HeartbeatScheduler(SendHeartbeatUseCase sendHeartbeatUseCase) {
        this.sendHeartbeatUseCase = sendHeartbeatUseCase;
    }

    @Scheduled(fixedRateString = "${app.kafka.heartbeat-interval-ms:5000}")
    public void triggerHeartbeat() {
        try {
            sendHeartbeatUseCase.sendHeartbeat();
        } catch (Exception ex) {
            log.warn("Heartbeat publish failed (broker may be temporarily unavailable): {}", ex.getMessage());
        }
    }
}
