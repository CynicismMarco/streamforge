package io.github.cynicismmarco.streamforge.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobConfigTest {

    @Test
    void loadsClasspathAndEnvironmentSpecificValues() {
        JobConfig config = JobConfig.load(new String[]{"--job", "test-job"});

        assertThat(config.getEnvironment()).isEqualTo("test");
        assertThat(config.get("demo.value")).isEqualTo("env");
        assertThat(config.getInt("demo.number", -1)).isEqualTo(20);
    }

    @Test
    void cliArgumentsOverrideAllOtherSources() {
        JobConfig config = JobConfig.load(new String[]{
                "--job", "test-job",
                "--demo.value=cli",
                "--demo.number", "99"
        });

        assertThat(config.get("demo.value")).isEqualTo("cli");
        assertThat(config.getInt("demo.number", -1)).isEqualTo(99);
    }

    @Test
    void externalFileReplacesClasspathConfiguration(@TempDir Path tempDir) throws IOException {
        Path file = tempDir.resolve("custom.properties");
        Files.writeString(file, "streamforge.env=staging\ncustom.flag=true\n");

        JobConfig config = JobConfig.load(new String[]{
                "--conf", file.toString(),
                "--custom.flag", "false"
        });

        assertThat(config.getEnvironment()).isEqualTo("staging");
        assertThat(config.get("demo.value")).isNull();
        assertThat(config.getBoolean("custom.flag", true)).isFalse();
    }

    @Test
    void resolvesSystemPropertiesAndDefaults() {
        System.setProperty("streamforge.test.value", "resolved");
        try {
            Map<String, String> values = new LinkedHashMap<>();
            values.put("resolved", "${streamforge.test.value}");
            values.put("fallback", "${streamforge.test.missing:default-value}");

            JobConfig config = JobConfig.of(values);

            assertThat(config.get("resolved")).isEqualTo("resolved");
            assertThat(config.get("fallback")).isEqualTo("default-value");
        } finally {
            System.clearProperty("streamforge.test.value");
        }
    }

    @Test
    void failsOnUnresolvedPlaceholderWithoutDefault() {
        JobConfig config = JobConfig.of(Map.of("broken", "${streamforge.test.missing}"));

        assertThatThrownBy(() -> config.get("broken"))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("streamforge.test.missing");
    }

    @Test
    void exposesPropertiesByPrefix() {
        JobConfig config = JobConfig.of(Map.of(
                "kafka.input.property.security.protocol", "SASL_SSL",
                "kafka.input.topic", "events"));
        Map<String, String> properties = new LinkedHashMap<>();

        config.forEachWithPrefix("kafka.input.property.", properties::put);

        assertThat(properties)
                .containsExactly(Map.entry("security.protocol", "SASL_SSL"));
    }

    @Test
    void reportsInvalidNumericValues() {
        JobConfig config = JobConfig.of(Map.of("retries", "many"));

        assertThatThrownBy(() -> config.getInt("retries", 3))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("retries");
    }

    @Test
    void failsOnMissingRequiredValue() {
        JobConfig config = JobConfig.of(Map.of());

        assertThatThrownBy(() -> config.getRequired("kafka.bootstrap.servers"))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("kafka.bootstrap.servers");
    }

    @Test
    void rejectsMalformedArguments() {
        assertThatThrownBy(() -> JobConfig.load(new String[]{"--flag"}))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("Missing value");
        assertThatThrownBy(() -> JobConfig.load(new String[]{"value"}))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("Unsupported argument");
    }

    @Test
    void parsesCommaSeparatedLists() {
        JobConfig config = JobConfig.of(Map.of("levels", " ERROR, WARN ,, INFO "));

        assertThat(config.getList("levels")).containsExactly("ERROR", "WARN", "INFO");
    }

    @Test
    void masksSensitiveValuesInToString() {
        JobConfig config = JobConfig.of(Map.of("db.password", "super-secret", "name", "visible"));

        assertThat(config.toString())
                .contains("db.password=******")
                .contains("name=visible")
                .doesNotContain("super-secret");
    }
}
