package ru.kutalev.strategy.infrastructure.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Loads optional local .env file strictly as UTF-8 (avoiding ISO-8859-1 mojibake
 * of standard Java .properties loading) with lower priority than OS/Docker env vars.
 */
public class DotEnvInitializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

    private static final Logger log = LoggerFactory.getLogger(DotEnvInitializer.class);
    static final String PROPERTY_SOURCE_NAME = "dotenv-utf8";

    private final Path envFilePath;

    public DotEnvInitializer(Path envFilePath) {
        this.envFilePath = envFilePath;
    }

    public static DotEnvInitializer forWorkingDirectory() {
        return new DotEnvInitializer(Path.of(".env"));
    }

    @Override
    public void initialize(ConfigurableApplicationContext applicationContext) {
        if (!Files.isRegularFile(envFilePath)) {
            return;
        }
        try {
            Map<String, Object> parsed = parseDotEnv(Files.readAllLines(envFilePath, StandardCharsets.UTF_8));
            if (!parsed.isEmpty()) {
                applicationContext.getEnvironment()
                        .getPropertySources()
                        .addLast(new MapPropertySource(PROPERTY_SOURCE_NAME, parsed));
                log.info("Loaded {} entries from {} as UTF-8", parsed.size(), envFilePath.getFileName());
            }
        } catch (IOException ex) {
            log.warn("Failed to read {}: {}", envFilePath.getFileName(), ex.getMessage());
        }
    }

    static Map<String, Object> parseDotEnv(List<String> lines) {
        Map<String, Object> values = new LinkedHashMap<>();
        for (String rawLine : lines) {
            String line = rawLine.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            if (line.startsWith("\uFEFF")) {
                line = line.substring(1).trim();
            }
            int eq = line.indexOf('=');
            if (eq <= 0) {
                continue;
            }
            String key = line.substring(0, eq).trim();
            String value = line.substring(eq + 1).trim();
            if (value.length() >= 2
                    && ((value.startsWith("\"") && value.endsWith("\""))
                    || (value.startsWith("'") && value.endsWith("'")))) {
                value = value.substring(1, value.length() - 1);
            }
            if (!key.isEmpty()) {
                values.put(key, value);
            }
        }
        return values;
    }
}
