package io.github.cynicismmarco.streamforge.connectors.redis;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedisClusterSinkBuilderTest {

    @Test
    void requiresNodes() {
        assertThatThrownBy(() -> RedisClusterSinkBuilder.<String>builder()
                .keyMapper(value -> value)
                .valueMapper(value -> value)
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("nodes");
    }

    @Test
    void requiresMappers() {
        assertThatThrownBy(() -> RedisClusterSinkBuilder.<String>builder()
                .nodes("localhost:6379")
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("keyMapper");
    }

    @Test
    void rejectsInvalidPoolSizes() {
        assertThatThrownBy(() -> RedisClusterSinkBuilder.<String>builder()
                .nodes("localhost:6379")
                .maxTotal(2)
                .maxIdle(3)
                .keyMapper(value -> value)
                .valueMapper(value -> value)
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("pool sizes");
    }

    @Test
    void rejectsMalformedNodes() {
        assertThatThrownBy(() -> RedisClusterSinkBuilder.<String>builder()
                .nodes("localhost:abc")
                .keyMapper(value -> value)
                .valueMapper(value -> value)
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("port");

        assertThatThrownBy(() -> RedisClusterSinkBuilder.<String>builder()
                .nodes("localhost")
                .keyMapper(value -> value)
                .valueMapper(value -> value)
                .build())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("host:port");
    }
}
