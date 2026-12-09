package ru.kutalev.strategy.application.port.out;

import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.RegistrationState;

public interface MessagePublisherPort {

    void publishRegistrationRequest(String requestEventId);

    void publishHeartbeat(RegistrationState state);

    void publishRecommendation(Recommendation recommendation);
}
