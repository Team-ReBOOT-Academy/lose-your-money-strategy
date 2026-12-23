package ru.kutalev.strategy.domain.model;

import java.time.LocalDate;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;

public class StrategyState {

    private final InstrumentKey key;
    private Long lastSequenceNumber;
    private LocalDate currentTradingDate;
    private int lastKnownLotSize;
    private int openPositionLots;
    private Long lastExecutionSequenceNumber;
    private final Deque<CandleSnapshot> recentCandles;

    public StrategyState(InstrumentKey key) {
        this(key, null, null, 1, 0, null, List.of());
    }

    public StrategyState(
            InstrumentKey key,
            Long lastSequenceNumber,
            LocalDate currentTradingDate,
            int lastKnownLotSize,
            int openPositionLots,
            Long lastExecutionSequenceNumber,
            List<CandleSnapshot> recentCandles
    ) {
        this.key = Objects.requireNonNull(key, "InstrumentKey must not be null");
        this.lastSequenceNumber = lastSequenceNumber;
        this.currentTradingDate = currentTradingDate;
        this.lastKnownLotSize = Math.max(1, lastKnownLotSize);
        this.openPositionLots = openPositionLots;
        this.lastExecutionSequenceNumber = lastExecutionSequenceNumber;
        this.recentCandles = new ArrayDeque<>(recentCandles == null ? List.of() : recentCandles);
    }

    public synchronized DataQuality evaluateOrderAndAdvance(long sequenceNumber) {
        if (lastSequenceNumber == null) {
            lastSequenceNumber = sequenceNumber;
            return DataQuality.OK;
        }
        if (sequenceNumber <= lastSequenceNumber) {
            return DataQuality.DEGRADED;
        }
        lastSequenceNumber = sequenceNumber;
        return DataQuality.OK;
    }

    public synchronized void recordCandleForDate(CandleSnapshot snapshot, int maxWindowSize, int lotSize) {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        if (maxWindowSize <= 0) {
            throw new IllegalArgumentException("maxWindowSize must be positive");
        }
        this.lastKnownLotSize = Math.max(1, lotSize);

        // Keep indicator state isolated per tradingDate without filtering weekend dates.
        if (currentTradingDate == null || !currentTradingDate.equals(snapshot.tradingDate())) {
            recentCandles.clear();
            currentTradingDate = snapshot.tradingDate();
        }

        recentCandles.addLast(snapshot);
        while (recentCandles.size() > maxWindowSize) {
            recentCandles.removeFirst();
        }
    }

    public synchronized void applyOptimisticSignal(TradingSignal signal, int quantityLots, boolean closeEffect) {
        if (signal == null || signal == TradingSignal.HOLD) {
            return;
        }
        if (closeEffect) {
            openPositionLots = 0;
            return;
        }
        if (signal == TradingSignal.BUY) {
            openPositionLots += quantityLots;
        } else if (signal == TradingSignal.SELL) {
            openPositionLots -= quantityLots;
        }
    }

    public synchronized boolean applyExecutionResult(long sequenceNumber, int portfolioPositionShares) {
        if (lastExecutionSequenceNumber != null && sequenceNumber < lastExecutionSequenceNumber) {
            return false;
        }
        lastExecutionSequenceNumber = sequenceNumber;
        int lots = portfolioPositionShares / lastKnownLotSize;
        if (portfolioPositionShares != 0 && lots == 0) {
            lots = Integer.signum(portfolioPositionShares);
        }
        openPositionLots = lots;
        return true;
    }

    public InstrumentKey getKey() {
        return key;
    }

    public synchronized Long getLastSequenceNumber() {
        return lastSequenceNumber;
    }

    public synchronized LocalDate getCurrentTradingDate() {
        return currentTradingDate;
    }

    public synchronized int getLastKnownLotSize() {
        return lastKnownLotSize;
    }

    public synchronized int getOpenPositionLots() {
        return openPositionLots;
    }

    public synchronized void setOpenPositionLots(int openPositionLots) {
        this.openPositionLots = openPositionLots;
    }

    public synchronized Long getLastExecutionSequenceNumber() {
        return lastExecutionSequenceNumber;
    }

    public synchronized List<CandleSnapshot> getRecentCandles() {
        return List.copyOf(recentCandles);
    }
}
