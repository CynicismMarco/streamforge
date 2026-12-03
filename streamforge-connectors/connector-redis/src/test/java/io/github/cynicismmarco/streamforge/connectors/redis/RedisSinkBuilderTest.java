package io.github.cynicismmarco.streamforge.connectors.redis;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedisSinkBuilderTest {

    @Test
    void requiresHost() {
        assertThatThrownBy(() -> RedisSinkBuilder.<String>builder()
                .keyMapper(value -> value)
                .valueMapper(value -> value)
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("host");
    }

    @Test
    void requiresMappers() {
        assertThatThrownBy(() -> RedisSinkBuilder.<String>builder()
                .host("localhost")
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("keyMapper");
    }
}
