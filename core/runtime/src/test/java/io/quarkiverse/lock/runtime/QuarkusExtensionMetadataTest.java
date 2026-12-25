package io.quarkiverse.lock.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;

class QuarkusExtensionMetadataTest {

    @Test
    void declaresQuarkusFourAsItsMinimumPlatformLine() throws IOException {
        Properties properties = new Properties();
        try (InputStream input = getClass().getClassLoader().getResourceAsStream("META-INF/quarkus-extension.properties")) {
            assertThat(input).isNotNull();
            properties.load(input);
        }

        assertThat(properties.getProperty("requires-quarkus-version")).startsWith("[4.0,");
    }

    @Test
    void declaresJavaTwentyOneAsItsMinimumRuntime() throws IOException {
        String descriptor;
        try (InputStream input = getClass().getClassLoader().getResourceAsStream("META-INF/quarkus-extension.json")) {
            assertThat(input).isNotNull();
            descriptor = new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }

        assertThat(Pattern.compile("\\\"minimum-java-version\\\"\\s*:\\s*\\\"21\\\"").matcher(descriptor).find())
                .isTrue();
    }
}
