package io.github.cynicismmarco.streamforge.connectors.hbase;

import java.io.Serializable;

/**
 * Converts a stream record into a single HBase cell value.
 */
@FunctionalInterface
public interface HBaseValueMapper<T> extends Serializable {

    String map(T value);
}
