package io.github.cynicismmarco.streamforge.connectors.elasticsearch;

import java.io.Serializable;

/**
 * Extracts the document id from a stream record.
 */
@FunctionalInterface
public interface ElasticsearchIdMapper<T> extends Serializable {

    String map(T value);
}
