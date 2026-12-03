package io.github.cynicismmarco.streamforge.connectors.redis;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;

/**
 * Fluent builder for a pipelined Redis sink.
 *
 * <pre>{@code
 * RedisSink<Event> sink = RedisSinkBuilder.<Event>builder()
 *         .host("localhost")
 *         .keyMapper(event -> "event:" + event.id)
 *         .valueMapper(JsonUtils::toJson)
 *         .ttlSeconds(3600)
 *         .build();
 * }</pre>
 */
public final class RedisSinkBuilder<T> {

    private String host;
    private int port = 6379;
    private String password;
    private int database;
    private int timeoutMs = 2_000;
    private long ttlSeconds;
    private int batchSize = 500;
    private RedisKeyMapper<T> keyMapper;
    private RedisValueMapper<T> valueMapper;

    private RedisSinkBuilder() {
    }

    public static <T> RedisSinkBuilder<T> builder() {
        return new RedisSinkBuilder<>();
    }

    public RedisSinkBuilder<T> host(String value) {
        this.host = value;
        return this;
    }

    public RedisSinkBuilder<T> port(int value) {
        this.port = value;
        return this;
    }

    public RedisSinkBuilder<T> password(String value) {
        this.password = value;
        return this;
    }

    public RedisSinkBuilder<T> database(int value) {
        this.database = value;
        return this;
    }

    public RedisSinkBuilder<T> timeoutMs(int value) {
        this.timeoutMs = value;
        return this;
    }

    /**
     * Optional key expiry in seconds. Zero or negative values keep keys forever.
     */
    public RedisSinkBuilder<T> ttlSeconds(long value) {
        this.ttlSeconds = value;
        return this;
    }

    public RedisSinkBuilder<T> batchSize(int value) {
        this.batchSize = value;
        return this;
    }

    public RedisSinkBuilder<T> keyMapper(RedisKeyMapper<T> value) {
        this.keyMapper = value;
        return this;
    }

    public RedisSinkBuilder<T> valueMapper(RedisValueMapper<T> value) {
        this.valueMapper = value;
        return this;
    }

    public RedisSink<T> build() {
        if (host == null || host.isBlank()) {
            throw new ConfigurationException("Redis host is required.");
        }
        if (keyMapper == null) {
            throw new ConfigurationException("Redis keyMapper is required.");
        }
        if (valueMapper == null) {
            throw new ConfigurationException("Redis valueMapper is required.");
        }
        if (port <= 0 || port > 65_535) {
            throw new ConfigurationException("Redis port must be between 1 and 65535.");
        }
        if (batchSize <= 0) {
            throw new ConfigurationException("Redis batchSize must be greater than zero.");
        }
        return new RedisSink<>(host, port, password, database, timeoutMs,
                ttlSeconds, batchSize, keyMapper, valueMapper);
    }
}
