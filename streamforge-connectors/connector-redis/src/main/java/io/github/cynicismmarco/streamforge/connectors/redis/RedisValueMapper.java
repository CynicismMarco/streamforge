package io.github.cynicismmarco.streamforge.connectors.redis;

import java.io.Serializable;

/**
 * Converts a stream record into the Redis value payload.
 */
@FunctionalInterface
public interface RedisValueMapper<T> extends Serializable {

    String map(T value);
}
