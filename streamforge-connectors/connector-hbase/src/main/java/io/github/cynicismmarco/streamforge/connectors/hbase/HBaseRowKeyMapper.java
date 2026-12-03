package io.github.cynicismmarco.streamforge.connectors.hbase;

import java.io.Serializable;

/**
 * Extracts the HBase row key from a stream record.
 */
@FunctionalInterface
public interface HBaseRowKeyMapper<T> extends Serializable {

    String map(T value);
}
