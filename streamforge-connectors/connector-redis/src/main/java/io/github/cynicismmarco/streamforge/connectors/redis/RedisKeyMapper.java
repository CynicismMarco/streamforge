package io.github.cynicismmarco.streamforge.connectors.redis;

import java.io.Serializable;

/**
 * Extracts the Redis key from a stream record.
 */
@FunctionalInterface
public interface RedisKeyMapper<T> extends Serializable {

    String map(T value);
}
