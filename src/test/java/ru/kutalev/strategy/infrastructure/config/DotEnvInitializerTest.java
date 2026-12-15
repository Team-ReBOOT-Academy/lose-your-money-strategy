package ru.kutalev.strategy.infrastructure.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.support.GenericApplicationContext;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class DotEnvInitializerTest {

    @Test
    void loadsCyrillicValuesAsUtf8WithoutMojibake(@TempDir Path tempDir) throws Exception {
        Path envFile = tempDir.resolve(".env");
        Files.writeString(envFile, """
                # comment
                ACCOUNT_NAME=Гельфгат
                GROUP_ID="МПБ-401"
                KAFKA_ENABLED=true
                """, StandardCharsets.UTF_8);

        GenericApplicationContext context = new GenericApplicationContext();
        new DotEnvInitializer(envFile).initialize(context);

        assertThat(context.getEnvironment().getProperty("ACCOUNT_NAME")).isEqualTo("Гельфгат");
        assertThat(context.getEnvironment().getProperty("GROUP_ID")).isEqualTo("МПБ-401");
        assertThat(context.getEnvironment().getProperty("KAFKA_ENABLED")).isEqualTo("true");
    }
}
