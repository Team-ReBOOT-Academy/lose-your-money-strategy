package ru.kutalev.strategy.application.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.kutalev.strategy.application.port.out.MessagePublisherPort;
import ru.kutalev.strategy.domain.model.Candle;
import ru.kutalev.strategy.domain.model.ExecutionResult;
import ru.kutalev.strategy.domain.model.InstrumentKey;
import ru.kutalev.strategy.domain.model.Recommendation;
import ru.kutalev.strategy.domain.model.StrategyState;
import ru.kutalev.strategy.domain.model.TradingSignal;
import ru.kutalev.strategy.domain.strategy.BollingerBandsSettings;
import ru.kutalev.strategy.domain.strategy.BollingerBandsTradingStrategy;
import ru.kutalev.strategy.infrastructure.out.persistence.InMemoryStateRepositoryAdapter;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class ExecutionResultHandlingTest {

    private static final LocalDate DAY_1 = LocalDate.of(2026, 4, 3);
    private static final LocalDate DAY_2 = LocalDate.of(2026, 4, 6);

    private InMemoryStateRepositoryAdapter repository;
    private LifecycleService lifecycleService;
    private CandleProcessingService processingService;

    @BeforeEach
    void setUp() {
        MessagePublisherPort publisher = mock(MessagePublisherPort.class);
        repository = new InMemoryStateRepositoryAdapter();
        lifecycleService = new LifecycleService(publisher);
        lifecycleService.initiateRegistration();
        String reqId = lifecycleService.getRegistrationState().getPendingRequestEventId();
        lifecycleService.handleRegistrationResult(reqId, reqId, "REGISTERED", "OK");

        BollingerBandsTradingStrategy strategy = new BollingerBandsTradingStrategy(new BollingerBandsSettings(
                5,
                new BigDecimal("1.5"),
                1,
                new BigDecimal("0.0005")
        ));
        processingService = new CandleProcessingService(strategy, repository, publisher, lifecycleService);
    }

    @Test
    void isolatesStateAcrossDifferentRunsAndInstruments() {
        for (int i = 1; i <= 4; i++) {
            String price = (i % 2 == 0) ? "100.50" : "99.50";
            processingService.process(candle("run-1", "SBER", i, price, DAY_1, "MAIN_SESSION", 10));
            processingService.process(candle("run-1", "GAZP", i, "200.00", DAY_1, "MAIN_SESSION", 10));
        }

        // Only 1 candle for run-2/SBER -> must still be in warmup (independent from run-1/SBER).
        Optional<Recommendation> run2Rec = processingService.process(
                candle("run-2", "SBER", 1, "80.00", DAY_1, "MAIN_SESSION", 10)
        );
        assertThat(run2Rec).isPresent();
        assertThat(run2Rec.get().signal()).isEqualTo(TradingSignal.HOLD);
        assertThat(run2Rec.get().metadata()).containsEntry("phase", "WARMUP");

        // 5th candle for run-1/SBER with drop -> BUY, while run-1/GAZP stays flat HOLD.
        Optional<Recommendation> run1Sber = processingService.process(
                candle("run-1", "SBER", 5, "85.00", DAY_1, "MAIN_SESSION", 10)
        );
        Optional<Recommendation> run1Gazp = processingService.process(
                candle("run-1", "GAZP", 5, "200.00", DAY_1, "MAIN_SESSION", 10)
        );
        assertThat(run1Sber).isPresent();
        assertThat(run1Sber.get().signal()).isEqualTo(TradingSignal.BUY);
        assertThat(run1Gazp).isPresent();
        assertThat(run1Gazp.get().signal()).isEqualTo(TradingSignal.HOLD);
    }

    @Test
    void syncsAuthoritativePositionFromPlatformExecutionResultInLots() {
        // SBER lotSize = 10 -> 20 shares in portfolio == 2 lots.
        processingService.process(candle("run-1", "SBER", 1, "100.00", DAY_1, "MAIN_SESSION", 10));

        boolean applied = processingService.handle(new ExecutionResult(
                "res-ev-1", "exec-1", "rec-1", "run-1",
                "Gelfgat-m", "bollinger-bands-gelfgat", "SBER",
                1L, "EXECUTED", 20
        ));

        assertThat(applied).isTrue();
        StrategyState state = repository.getOrCreateState(new InstrumentKey("run-1", "SBER"));
        assertThat(state.getOpenPositionLots()).isEqualTo(2);

        // FLATTEN closes exactly 2 lots.
        Optional<Recommendation> close = processingService.process(
                candle("run-1", "SBER", 2, "101.00", DAY_1, "FLATTEN", 10)
        );
        assertThat(close).isPresent();
        assertThat(close.get().signal()).isEqualTo(TradingSignal.SELL);
        assertThat(close.get().suggestedQuantity()).isEqualTo(2);
        assertThat(close.get().metadata()).containsEntry("positionEffect", "CLOSE");
    }

    @Test
    void overridesOptimisticPositionWhenPlatformRejectsOrder() {
        for (int i = 1; i <= 4; i++) {
            processingService.process(candle("run-1", "SBER", i, (i % 2 == 0) ? "100.50" : "99.50", DAY_1, "MAIN_SESSION", 10));
        }
        Optional<Recommendation> buy = processingService.process(
                candle("run-1", "SBER", 5, "85.00", DAY_1, "MAIN_SESSION", 10)
        );
        assertThat(buy).isPresent();
        assertThat(buy.get().signal()).isEqualTo(TradingSignal.BUY);
        assertThat(repository.getOrCreateState(new InstrumentKey("run-1", "SBER")).getOpenPositionLots()).isEqualTo(1);

        // Platform rejected order -> actual portfolio position is 0.
        processingService.handle(new ExecutionResult(
                "res-ev-5", "exec-5", buy.get().recommendationId(), "run-1",
                "Gelfgat-m", "bollinger-bands-gelfgat", "SBER",
                5L, "REJECTED", 0
        ));

        // In FLATTEN, strategy must NOT emit phantom CLOSE because actual position is 0.
        Optional<Recommendation> flatten = processingService.process(
                candle("run-1", "SBER", 6, "85.00", DAY_1, "FLATTEN", 10)
        );
        assertThat(flatten).isPresent();
        assertThat(flatten.get().signal()).isEqualTo(TradingSignal.HOLD);
    }

    @Test
    void ignoresDuplicateAndStaleExecutionResults() {
        processingService.process(candle("run-1", "SBER", 10, "100.00", DAY_1, "MAIN_SESSION", 10));

        boolean first = processingService.handle(new ExecutionResult(
                "res-10", "exec-10", "rec-10", "run-1",
                "Gelfgat-m", "bollinger-bands-gelfgat", "SBER",
                10L, "EXECUTED", 30
        ));
        boolean duplicate = processingService.handle(new ExecutionResult(
                "res-10", "exec-10", "rec-10", "run-1",
                "Gelfgat-m", "bollinger-bands-gelfgat", "SBER",
                10L, "EXECUTED", 0
        ));
        boolean stale = processingService.handle(new ExecutionResult(
                "res-9", "exec-9", "rec-9", "run-1",
                "Gelfgat-m", "bollinger-bands-gelfgat", "SBER",
                9L, "EXECUTED", 0
        ));

        assertThat(first).isTrue();
        assertThat(duplicate).isFalse();
        assertThat(stale).isFalse();
        assertThat(repository.getOrCreateState(new InstrumentKey("run-1", "SBER")).getOpenPositionLots()).isEqualTo(3);
    }

    @Test
    void fullIntradayCycleClosesPositionBeforeNextTradingDate() {
        for (int i = 1; i <= 4; i++) {
            processingService.process(candle("run-1", "T", i, (i % 2 == 0) ? "100.50" : "99.50", DAY_1, "MAIN_SESSION", 1));
        }
        Recommendation entry = processingService.process(
                candle("run-1", "T", 5, "85.00", DAY_1, "MAIN_SESSION", 1)
        ).orElseThrow();
        assertThat(entry.signal()).isEqualTo(TradingSignal.BUY);

        Recommendation eodClose = processingService.process(
                candle("run-1", "T", 6, "98.00", DAY_1, "FLATTEN", 1)
        ).orElseThrow();
        assertThat(eodClose.signal()).isEqualTo(TradingSignal.SELL);
        assertThat(eodClose.metadata())
                .containsEntry("positionEffect", "CLOSE")
                .containsEntry("targetPosition", 0);
        assertThat(repository.getOrCreateState(new InstrumentKey("run-1", "T")).getOpenPositionLots()).isEqualTo(0);

        // Next trading date starts flat and resets indicator warmup.
        Recommendation nextDay = processingService.process(
                candle("run-1", "T", 7, "80.00", DAY_2, "MAIN_SESSION", 1)
        ).orElseThrow();
        assertThat(nextDay.signal()).isEqualTo(TradingSignal.HOLD);
        assertThat(nextDay.metadata())
                .containsEntry("phase", "WARMUP")
                .containsEntry("warmupCurrent", 1)
                .containsEntry("tradingDate", DAY_2.toString());
    }

    private static Candle candle(
            String runId,
            String ticker,
            long seq,
            String closePrice,
            LocalDate tradingDate,
            String sessionPhase,
            int lotSize
    ) {
        BigDecimal price = new BigDecimal(closePrice);
        return new Candle(
                runId + "-" + ticker + "-" + seq,
                runId + "-" + ticker + "-" + seq,
                runId,
                ticker,
                "",
                "RUB",
                lotSize,
                "1m",
                seq,
                Instant.parse("2026-04-03T08:00:00Z").plusSeconds(seq * 60),
                tradingDate,
                sessionPhase,
                price,
                price.add(new BigDecimal("0.10")),
                price.subtract(new BigDecimal("0.10")),
                price,
                500L,
                false
        );
    }
}
