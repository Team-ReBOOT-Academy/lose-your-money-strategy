package ru.kutalev.strategy.infrastructure.out.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.RegistrationState;

public class NoOpMessagePublisherAdapter implements MessagePublisherPort {

    private static final Logger log = LoggerFactory.getLogger(NoOpMessagePublisherAdapter.class);

    @Override
    public void publishRegistrationRequest(String requestEventId) {
        log.info("Kafka disabled: skipping registration request {}", requestEventId);
    }

    @Override
    public void publishHeartbeat(RegistrationState state) {
        log.debug("Kafka disabled: skipping heartbeat for instance {}", state.getInstanceId());
    }

    @Override
    public void publishRecommendation(Recommendation recommendation) {
        log.info("Kafka disabled: skipping recommendation {} for {} seq={}",
                recommendation.recommendationId(), recommendation.ticker(), recommendation.sequenceNumber());
    }
}
