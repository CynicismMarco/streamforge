package io.github.cynicismmarco.streamforge.connectors.hbase;

import io.github.cynicismmarco.streamforge.core.ConfigurationException;

/**
 * Fluent builder for a buffered HBase sink.
 *
 * <pre>{@code
 * HBaseSink<Event> sink = HBaseSinkBuilder.<Event>builder()
 *         .quorum("localhost")
 *         .table("events")
 *         .columnFamily("data")
 *         .qualifier("payload")
 *         .rowKeyMapper(event -> event.id)
 *         .valueMapper(JsonUtils::toJson)
 *         .build();
 * }</pre>
 */
public final class HBaseSinkBuilder<T> {

    private String quorum;
    private int clientPort = 2181;
    private String znodeParent = "/hbase";
    private String table;
    private String columnFamily;
    private String qualifier;
    private int batchSize = 500;
    private HBaseRowKeyMapper<T> rowKeyMapper;
    private HBaseValueMapper<T> valueMapper;

    private HBaseSinkBuilder() {
    }

    public static <T> HBaseSinkBuilder<T> builder() {
        return new HBaseSinkBuilder<>();
    }

    public HBaseSinkBuilder<T> quorum(String value) {
        this.quorum = value;
        return this;
    }

    public HBaseSinkBuilder<T> clientPort(int value) {
        this.clientPort = value;
        return this;
    }

    public HBaseSinkBuilder<T> znodeParent(String value) {
        this.znodeParent = value;
        return this;
    }

    public HBaseSinkBuilder<T> table(String value) {
        this.table = value;
        return this;
    }

    public HBaseSinkBuilder<T> columnFamily(String value) {
        this.columnFamily = value;
        return this;
    }

    public HBaseSinkBuilder<T> qualifier(String value) {
        this.qualifier = value;
        return this;
    }

    public HBaseSinkBuilder<T> batchSize(int value) {
        this.batchSize = value;
        return this;
    }

    public HBaseSinkBuilder<T> rowKeyMapper(HBaseRowKeyMapper<T> value) {
        this.rowKeyMapper = value;
        return this;
    }

    public HBaseSinkBuilder<T> valueMapper(HBaseValueMapper<T> value) {
        this.valueMapper = value;
        return this;
    }

    public HBaseSink<T> build() {
        if (quorum == null || quorum.isBlank()) {
            throw new ConfigurationException("HBase ZooKeeper quorum is required.");
        }
        if (table == null || table.isBlank()) {
            throw new ConfigurationException("HBase table is required.");
        }
        if (columnFamily == null || columnFamily.isBlank()) {
            throw new ConfigurationException("HBase columnFamily is required.");
        }
        if (qualifier == null || qualifier.isBlank()) {
            throw new ConfigurationException("HBase qualifier is required.");
        }
        if (rowKeyMapper == null) {
            throw new ConfigurationException("HBase rowKeyMapper is required.");
        }
        if (valueMapper == null) {
            throw new ConfigurationException("HBase valueMapper is required.");
        }
        if (clientPort <= 0 || clientPort > 65_535) {
            throw new ConfigurationException("HBase clientPort must be between 1 and 65535.");
        }
        if (batchSize <= 0) {
            throw new ConfigurationException("HBase batchSize must be greater than zero.");
        }
        return new HBaseSink<>(quorum, clientPort, znodeParent, table, columnFamily,
                qualifier, batchSize, rowKeyMapper, valueMapper);
    }
}
