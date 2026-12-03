package io.github.cynicismmarco.streamforge.connectors.redis;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;

/**
 * Fluent builder for a Redis Cluster sink.
 *
 * <pre>{@code
 * RedisClusterSink<Event> sink = RedisClusterSinkBuilder.<Event>builder()
 *         .nodes("redis-1:6379,redis-2:6379,redis-3:6379")
 *         .keyMapper(event -> "event:" + event.id)
 *         .valueMapper(JsonUtils::toJson)
 *         .build();
 * }</pre>
 */
public final class RedisClusterSinkBuilder<T> {

    private String nodes;
    private String password;
    private int connectionTimeoutMs = 2_000;
    private int socketTimeoutMs = 2_000;
    private int maxAttempts = 5;
    private String clientName = "streamforge";
    private int maxTotal = 8;
    private int maxIdle = 8;
    private int minIdle;
    private boolean blockWhenExhausted = true;
    private long maxWaitMillis = 2_000;
    private long ttlSeconds;
    private RedisKeyMapper<T> keyMapper;
    private RedisValueMapper<T> valueMapper;

    private RedisClusterSinkBuilder() {
    }

    public static <T> RedisClusterSinkBuilder<T> builder() {
        return new RedisClusterSinkBuilder<>();
    }

    /**
     * Comma separated cluster nodes, for example {@code host1:6379,host2:6379}.
     */
    public RedisClusterSinkBuilder<T> nodes(String value) {
        this.nodes = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> password(String value) {
        this.password = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> connectionTimeoutMs(int value) {
        this.connectionTimeoutMs = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> socketTimeoutMs(int value) {
        this.socketTimeoutMs = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> maxAttempts(int value) {
        this.maxAttempts = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> clientName(String value) {
        this.clientName = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> maxTotal(int value) {
        this.maxTotal = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> maxIdle(int value) {
        this.maxIdle = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> minIdle(int value) {
        this.minIdle = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> blockWhenExhausted(boolean value) {
        this.blockWhenExhausted = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> maxWaitMillis(long value) {
        this.maxWaitMillis = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> ttlSeconds(long value) {
        this.ttlSeconds = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> keyMapper(RedisKeyMapper<T> value) {
        this.keyMapper = value;
        return this;
    }

    public RedisClusterSinkBuilder<T> valueMapper(RedisValueMapper<T> value) {
        this.valueMapper = value;
        return this;
    }

    public RedisClusterSink<T> build() {
        if (nodes == null || nodes.isBlank()) {
            throw new ConfigurationException("Redis cluster nodes are required.");
        }
        for (String node : nodes.split(",")) {
            String value = node.trim();
            if (value.isEmpty()) {
                throw new ConfigurationException("Redis cluster nodes must not be empty.");
            }
            String[] parts = value.split(":");
            if (parts.length != 2 || parts[0].isBlank()) {
                throw new ConfigurationException(
                        "Invalid Redis cluster node '" + value + "'. Use host:port.");
            }
            try {
                int port = Integer.parseInt(parts[1].trim());
                if (port <= 0 || port > 65_535) {
                    throw new ConfigurationException(
                            "Invalid Redis cluster port in node '" + value + "'.");
                }
            } catch (NumberFormatException e) {
                throw new ConfigurationException(
                        "Invalid Redis cluster port in node '" + value + "'.", e);
            }
        }
        if (keyMapper == null) {
            throw new ConfigurationException("Redis cluster keyMapper is required.");
        }
        if (valueMapper == null) {
            throw new ConfigurationException("Redis cluster valueMapper is required.");
        }
        if (connectionTimeoutMs <= 0 || socketTimeoutMs <= 0) {
            throw new ConfigurationException("Redis cluster timeouts must be greater than zero.");
        }
        if (maxAttempts < 0) {
            throw new ConfigurationException("Redis cluster maxAttempts must not be negative.");
        }
        if (maxTotal <= 0) {
            throw new ConfigurationException("Redis cluster maxTotal must be greater than zero.");
        }
        if (maxIdle < 0 || minIdle < 0 || maxIdle > maxTotal) {
            throw new ConfigurationException("Redis cluster pool sizes are invalid.");
        }
        if (maxWaitMillis < 0) {
            throw new ConfigurationException("Redis cluster maxWaitMillis must not be negative.");
        }
        return new RedisClusterSink<>(nodes, password, connectionTimeoutMs, socketTimeoutMs,
                maxAttempts, clientName, maxTotal, maxIdle, minIdle,
                blockWhenExhausted, maxWaitMillis, ttlSeconds, keyMapper, valueMapper);
    }
}
