package io.github.cynicismmarco.streamforge.connectors.redis;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Pipeline;

/**
 * Pipelined Redis sink that flushes on batch boundaries and before checkpoints.
 */
public final class RedisSink<T> extends RichSinkFunction<T> implements CheckpointedFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(RedisSink.class);

    private final String host;
    private final int port;
    private final String password;
    private final int database;
    private final int timeoutMs;
    private final long ttlSeconds;
    private final int batchSize;
    private final RedisKeyMapper<T> keyMapper;
    private final RedisValueMapper<T> valueMapper;

    private transient JedisPool pool;
    private transient Jedis jedis;
    private transient Pipeline pipeline;
    private transient int pending;

    RedisSink(String host, int port, String password, int database, int timeoutMs,
              long ttlSeconds, int batchSize, RedisKeyMapper<T> keyMapper,
              RedisValueMapper<T> valueMapper) {
        this.host = host;
        this.port = port;
        this.password = password;
        this.database = database;
        this.timeoutMs = timeoutMs;
        this.ttlSeconds = ttlSeconds;
        this.batchSize = batchSize;
        this.keyMapper = keyMapper;
        this.valueMapper = valueMapper;
    }

    @Override
    public void open(Configuration parameters) {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(8);
        poolConfig.setMaxIdle(8);
        pool = new JedisPool(poolConfig, host, port, timeoutMs,
                password == null || password.isBlank() ? null : password, database);
        jedis = pool.getResource();
        pipeline = jedis.pipelined();
    }

    @Override
    public void invoke(T value, Context context) {
        String key = keyMapper.map(value);
        if (key == null || key.isBlank()) {
            LOG.warn("Skipping Redis record with an empty key: {}", value);
            return;
        }
        String payload = valueMapper.map(value);
        if (payload == null) {
            LOG.warn("Skipping Redis record with a null payload for key {}", key);
            return;
        }
        if (ttlSeconds > 0) {
            pipeline.setex(key, ttlSeconds, payload);
        } else {
            pipeline.set(key, payload);
        }
        pending++;
        if (pending >= batchSize) {
            flush();
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) {
        flush();
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // stateless sink
    }

    @Override
    public void close() throws Exception {
        try {
            flush();
        } finally {
            if (pipeline != null) {
                pipeline.close();
                pipeline = null;
            }
            if (jedis != null) {
                jedis.close();
                jedis = null;
            }
            if (pool != null) {
                pool.close();
                pool = null;
            }
        }
    }

    private void flush() {
        if (pipeline == null || pending == 0) {
            return;
        }
        pipeline.sync();
        pending = 0;
    }
}
