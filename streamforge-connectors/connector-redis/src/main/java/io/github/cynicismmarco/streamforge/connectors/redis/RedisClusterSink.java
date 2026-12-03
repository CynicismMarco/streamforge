package io.github.cynicismmarco.streamforge.connectors.redis;

import io.github.cynicismmarco.streamforge.core.StreamForgeException;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.Connection;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisClientConfig;
import redis.clients.jedis.JedisCluster;

import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Redis Cluster sink using a shared {@link JedisCluster} connection.
 *
 * <p>Jedis Cluster does not expose a pipeline across slots, so every record is
 * written directly. SET and SETEX are idempotent for the same key and value.</p>
 */
public final class RedisClusterSink<T> extends RichSinkFunction<T> {

    private static final long serialVersionUID = 1L;

    private final String nodes;
    private final String password;
    private final int connectionTimeoutMs;
    private final int socketTimeoutMs;
    private final int maxAttempts;
    private final String clientName;
    private final int maxTotal;
    private final int maxIdle;
    private final int minIdle;
    private final boolean blockWhenExhausted;
    private final long maxWaitMillis;
    private final long ttlSeconds;
    private final RedisKeyMapper<T> keyMapper;
    private final RedisValueMapper<T> valueMapper;

    private transient JedisCluster cluster;

    RedisClusterSink(String nodes, String password, int connectionTimeoutMs,
                     int socketTimeoutMs, int maxAttempts, String clientName,
                     int maxTotal, int maxIdle, int minIdle, boolean blockWhenExhausted,
                     long maxWaitMillis, long ttlSeconds,
                     RedisKeyMapper<T> keyMapper, RedisValueMapper<T> valueMapper) {
        this.nodes = nodes;
        this.password = password;
        this.connectionTimeoutMs = connectionTimeoutMs;
        this.socketTimeoutMs = socketTimeoutMs;
        this.maxAttempts = maxAttempts;
        this.clientName = clientName;
        this.maxTotal = maxTotal;
        this.maxIdle = maxIdle;
        this.minIdle = minIdle;
        this.blockWhenExhausted = blockWhenExhausted;
        this.maxWaitMillis = maxWaitMillis;
        this.ttlSeconds = ttlSeconds;
        this.keyMapper = keyMapper;
        this.valueMapper = valueMapper;
    }

    @Override
    public void open(Configuration parameters) {
        Set<HostAndPort> nodeSet = new LinkedHashSet<>();
        for (String node : nodes.split(",")) {
            String value = node.trim();
            if (!value.isEmpty()) {
                nodeSet.add(parseNode(value));
            }
        }
        if (nodeSet.isEmpty()) {
            throw new StreamForgeException("No Redis cluster node configured.");
        }

        JedisClientConfig clientConfig = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(connectionTimeoutMs)
                .socketTimeoutMillis(socketTimeoutMs)
                .password(password == null || password.isBlank() ? null : password)
                .clientName(clientName == null || clientName.isBlank() ? null : clientName)
                .build();

        GenericObjectPoolConfig<Connection> poolConfig = new GenericObjectPoolConfig<>();
        poolConfig.setMaxTotal(maxTotal);
        poolConfig.setMaxIdle(maxIdle);
        poolConfig.setMinIdle(minIdle);
        poolConfig.setBlockWhenExhausted(blockWhenExhausted);
        poolConfig.setMaxWait(Duration.ofMillis(maxWaitMillis));

        cluster = new JedisCluster(nodeSet, clientConfig, maxAttempts, poolConfig);
    }

    @Override
    public void invoke(T value, Context context) {
        String key = keyMapper.map(value);
        if (key == null || key.isBlank()) {
            throw new StreamForgeException("Redis cluster key must not be blank.");
        }
        String payload = valueMapper.map(value);
        if (payload == null) {
            throw new StreamForgeException(
                    "Redis cluster valueMapper returned null for key " + key);
        }
        if (ttlSeconds > 0) {
            cluster.setex(key, ttlSeconds, payload);
        } else {
            cluster.set(key, payload);
        }
    }

    @Override
    public void close() throws Exception {
        if (cluster != null) {
            cluster.close();
            cluster = null;
        }
    }

    private HostAndPort parseNode(String value) {
        String[] parts = value.split(":");
        if (parts.length != 2) {
            throw new StreamForgeException(
                    "Invalid Redis cluster node '" + value + "'. Use host:port.");
        }
        try {
            return new HostAndPort(parts[0].trim(), Integer.parseInt(parts[1].trim()));
        } catch (NumberFormatException e) {
            throw new StreamForgeException(
                    "Invalid Redis cluster port in node '" + value + "'.", e);
        }
    }
}
