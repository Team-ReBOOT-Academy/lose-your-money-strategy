package ru.kutalev.strategy.domain.model;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class RegistrationState {

    private final String instanceId;
    private final Instant startedAt;
    private final AtomicReference<RegistrationStatus> status = new AtomicReference<>(RegistrationStatus.NOT_REGISTERED);
    private final AtomicReference<String> pendingRequestEventId = new AtomicReference<>();
    private final AtomicReference<String> lastReason = new AtomicReference<>();
    private final AtomicLong processedCandles = new AtomicLong(0);
    private final AtomicLong publishedRecommendations = new AtomicLong(0);
    private final AtomicReference<Long> lastProcessedSequenceNumber = new AtomicReference<>();

    public RegistrationState() {
        this(UUID.randomUUID().toString(), Instant.now());
    }

    public RegistrationState(String instanceId, Instant startedAt) {
        if (instanceId == null || instanceId.isBlank()) {
            throw new IllegalArgumentException("instanceId must not be blank");
        }
        if (startedAt == null) {
            throw new IllegalArgumentException("startedAt must not be null");
        }
        this.instanceId = instanceId;
        this.startedAt = startedAt;
    }

    public synchronized void markPending(String requestEventId) {
        if (requestEventId == null || requestEventId.isBlank()) {
            throw new IllegalArgumentException("requestEventId must not be blank");
        }
        this.pendingRequestEventId.set(requestEventId);
        this.status.set(RegistrationStatus.PENDING);
        this.lastReason.set("Registration request sent");
    }

    public synchronized boolean matchesRequest(String causationId) {
        String pendingId = this.pendingRequestEventId.get();
        return pendingId != null && pendingId.equals(causationId);
    }

    public synchronized void markRegistered(String reason) {
        this.status.set(RegistrationStatus.REGISTERED);
        this.lastReason.set(reason);
    }

    public synchronized void markRejected(String reason) {
        this.status.set(RegistrationStatus.REJECTED);
        this.lastReason.set(reason);
    }

    public boolean canPublishRecommendations() {
        return this.status.get() == RegistrationStatus.REGISTERED;
    }

    public void recordCandleProcessed(long sequenceNumber) {
        this.processedCandles.incrementAndGet();
        this.lastProcessedSequenceNumber.set(sequenceNumber);
    }

    public void recordRecommendationPublished() {
        this.publishedRecommendations.incrementAndGet();
    }

    public String getInstanceId() {
        return instanceId;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public RegistrationStatus getStatus() {
        return status.get();
    }

    public String getPendingRequestEventId() {
        return pendingRequestEventId.get();
    }

    public String getLastReason() {
        return lastReason.get();
    }

    public long getProcessedCandles() {
        return processedCandles.get();
    }

    public long getPublishedRecommendations() {
        return publishedRecommendations.get();
    }

    public Long getLastProcessedSequenceNumber() {
        return lastProcessedSequenceNumber.get();
    }
}
