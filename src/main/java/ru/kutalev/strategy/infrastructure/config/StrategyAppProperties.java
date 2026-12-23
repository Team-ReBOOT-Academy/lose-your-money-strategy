package ru.kutalev.strategy.infrastructure.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.math.BigDecimal;

@ConfigurationProperties(prefix = "app")
public class StrategyAppProperties {

    private String serviceName = "lose-your-money-strategy";
    private String version = "1.0.0";
    private Account account = new Account();
    private Kafka kafka = new Kafka();
    private Strategy strategy = new Strategy();
    private Db db = new Db();

    public String getServiceName() {
        return serviceName;
    }

    public void setServiceName(String serviceName) {
        this.serviceName = serviceName;
    }

    public String getVersion() {
        return version;
    }

    public void setVersion(String version) {
        this.version = version;
    }

    public Account getAccount() {
        return account;
    }

    public void setAccount(Account account) {
        this.account = account;
    }

    public Kafka getKafka() {
        return kafka;
    }

    public void setKafka(Kafka kafka) {
        this.kafka = kafka;
    }

    public Strategy getStrategy() {
        return strategy;
    }

    public void setStrategy(Strategy strategy) {
        this.strategy = strategy;
    }

    public Db getDb() {
        return db;
    }

    public void setDb(Db db) {
        this.db = db;
    }

    public static class Account {
        private String secretKey = "";
        private String accountId = "";
        private String accountName = "";
        private String groupId = "";
        private String strategyId = "";
        private String strategyName = "Hold Strategy Stub";
        private String description = "Clean Architecture strategy service";

        public String getSecretKey() {
            return secretKey;
        }

        public void setSecretKey(String secretKey) {
            this.secretKey = secretKey;
        }

        public String getAccountId() {
            return accountId;
        }

        public void setAccountId(String accountId) {
            this.accountId = accountId;
        }

        public String getAccountName() {
            return accountName;
        }

        public void setAccountName(String accountName) {
            this.accountName = accountName;
        }

        public String getGroupId() {
            return groupId;
        }

        public void setGroupId(String groupId) {
            this.groupId = groupId;
        }

        public String getStrategyId() {
            return strategyId;
        }

        public void setStrategyId(String strategyId) {
            this.strategyId = strategyId;
        }

        public String getStrategyName() {
            return strategyName;
        }

        public void setStrategyName(String strategyName) {
            this.strategyName = strategyName;
        }

        public String getDescription() {
            return description;
        }

        public void setDescription(String description) {
            this.description = description;
        }
    }

    public static class Kafka {
        private boolean enabled = false;
        private String bootstrapServers = "omsu.7bits.it:9094";
        private String username = "";
        private String password = "";
        private String groupId = "lose-your-money-strategy-v1";
        private long sendTimeoutSeconds = 5;
        private boolean seekCandlesToEndOnStartup = false;
        private Topics topics = new Topics();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getBootstrapServers() {
            return bootstrapServers;
        }

        public void setBootstrapServers(String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
        }

        public String getUsername() {
            return username;
        }

        public void setUsername(String username) {
            this.username = username;
        }

        public String getPassword() {
            return password;
        }

        public void setPassword(String password) {
            this.password = password;
        }

        public String getGroupId() {
            return groupId;
        }

        public void setGroupId(String groupId) {
            this.groupId = groupId;
        }

        public long getSendTimeoutSeconds() {
            return sendTimeoutSeconds;
        }

        public void setSendTimeoutSeconds(long sendTimeoutSeconds) {
            this.sendTimeoutSeconds = sendTimeoutSeconds;
        }

        public boolean isSeekCandlesToEndOnStartup() {
            return seekCandlesToEndOnStartup;
        }

        public void setSeekCandlesToEndOnStartup(boolean seekCandlesToEndOnStartup) {
            this.seekCandlesToEndOnStartup = seekCandlesToEndOnStartup;
        }

        public Topics getTopics() {
            return topics;
        }

        public void setTopics(Topics topics) {
            this.topics = topics;
        }
    }

    public static class Topics {
        private String candles = "";
        private String registrationRequest = "account.registration.request";
        private String registrationResult = "account.registration.result";
        private String heartbeat = "account.service.heartbeat";
        private String recommendationCreated = "strategy.recommendation.created";
        private String recommendationResult = "strategy.recommendation.result";

        public String getCandles() {
            return candles;
        }

        public void setCandles(String candles) {
            this.candles = candles;
        }

        public String getRegistrationRequest() {
            return registrationRequest;
        }

        public void setRegistrationRequest(String registrationRequest) {
            this.registrationRequest = registrationRequest;
        }

        public String getRegistrationResult() {
            return registrationResult;
        }

        public void setRegistrationResult(String registrationResult) {
            this.registrationResult = registrationResult;
        }

        public String getHeartbeat() {
            return heartbeat;
        }

        public void setHeartbeat(String heartbeat) {
            this.heartbeat = heartbeat;
        }

        public String getRecommendationCreated() {
            return recommendationCreated;
        }

        public void setRecommendationCreated(String recommendationCreated) {
            this.recommendationCreated = recommendationCreated;
        }

        public String getRecommendationResult() {
            return recommendationResult;
        }

        public void setRecommendationResult(String recommendationResult) {
            this.recommendationResult = recommendationResult;
        }
    }

    public static class Strategy {
        private String type = "bollinger-bands";
        private int windowSize = 20;
        private BigDecimal stdDevMultiplier = new BigDecimal("2.0");
        private int orderQuantityLots = 1;
        private BigDecimal minBandwidthRatio = new BigDecimal("0.0005");

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public int getWindowSize() {
            return windowSize;
        }

        public void setWindowSize(int windowSize) {
            this.windowSize = windowSize;
        }

        public BigDecimal getStdDevMultiplier() {
            return stdDevMultiplier;
        }

        public void setStdDevMultiplier(BigDecimal stdDevMultiplier) {
            this.stdDevMultiplier = stdDevMultiplier;
        }

        public int getOrderQuantityLots() {
            return orderQuantityLots;
        }

        public void setOrderQuantityLots(int orderQuantityLots) {
            this.orderQuantityLots = orderQuantityLots;
        }

        public BigDecimal getMinBandwidthRatio() {
            return minBandwidthRatio;
        }

        public void setMinBandwidthRatio(BigDecimal minBandwidthRatio) {
            this.minBandwidthRatio = minBandwidthRatio;
        }
    }

    public static class Db {
        private boolean enabled = false;
        private String url = "jdbc:postgresql://localhost:5432/strategy_db";
        private String username = "strategy";
        private String password = "";
        private boolean flywayEnabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getUrl() {
            return url;
        }

        public void setUrl(String url) {
            this.url = url;
        }

        public String getUsername() {
            return username;
        }

        public void setUsername(String username) {
            this.username = username;
        }

        public String getPassword() {
            return password;
        }

        public void setPassword(String password) {
            this.password = password;
        }

        public boolean isFlywayEnabled() {
            return flywayEnabled;
        }

        public void setFlywayEnabled(boolean flywayEnabled) {
            this.flywayEnabled = flywayEnabled;
        }
    }
}
