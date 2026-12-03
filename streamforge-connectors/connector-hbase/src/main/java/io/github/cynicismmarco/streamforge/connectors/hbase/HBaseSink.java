package io.github.cynicismmarco.streamforge.connectors.hbase;

import io.github.cynicismmarco.streamforge.core.StreamForgeException;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.BufferedMutator;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;

/**
 * Buffered HBase sink that flushes on batch boundaries and before checkpoints.
 */
public final class HBaseSink<T> extends RichSinkFunction<T> implements CheckpointedFunction {

    private static final long serialVersionUID = 1L;

    private final String quorum;
    private final int clientPort;
    private final String znodeParent;
    private final String table;
    private final String columnFamily;
    private final String qualifier;
    private final int batchSize;
    private final HBaseRowKeyMapper<T> rowKeyMapper;
    private final HBaseValueMapper<T> valueMapper;

    private transient Connection connection;
    private transient BufferedMutator mutator;
    private transient int pending;

    HBaseSink(String quorum, int clientPort, String znodeParent, String table,
              String columnFamily, String qualifier, int batchSize,
              HBaseRowKeyMapper<T> rowKeyMapper, HBaseValueMapper<T> valueMapper) {
        this.quorum = quorum;
        this.clientPort = clientPort;
        this.znodeParent = znodeParent;
        this.table = table;
        this.columnFamily = columnFamily;
        this.qualifier = qualifier;
        this.batchSize = batchSize;
        this.rowKeyMapper = rowKeyMapper;
        this.valueMapper = valueMapper;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        org.apache.hadoop.conf.Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.zookeeper.quorum", quorum);
        conf.set("hbase.zookeeper.property.clientPort", String.valueOf(clientPort));
        conf.set("zookeeper.znode.parent", znodeParent);
        connection = ConnectionFactory.createConnection(conf);
        mutator = connection.getBufferedMutator(TableName.valueOf(table));
        pending = 0;
    }

    @Override
    public void invoke(T value, Context context) {
        String rowKey = rowKeyMapper.map(value);
        if (rowKey == null || rowKey.isBlank()) {
            throw new StreamForgeException("HBase row key must not be blank.");
        }
        String payload = valueMapper.map(value);
        if (payload == null) {
            payload = "";
        }
        Put put = new Put(Bytes.toBytes(rowKey));
        put.addColumn(Bytes.toBytes(columnFamily), Bytes.toBytes(qualifier),
                Bytes.toBytes(payload));
        try {
            mutator.mutate(put);
        } catch (IOException e) {
            throw new StreamForgeException("HBase mutation failed for row " + rowKey, e);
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
            if (mutator != null) {
                mutator.close();
                mutator = null;
            }
            if (connection != null) {
                connection.close();
                connection = null;
            }
        }
    }

    private void flush() {
        if (mutator == null || pending == 0) {
            return;
        }
        try {
            mutator.flush();
        } catch (IOException e) {
            throw new StreamForgeException("HBase flush failed", e);
        }
        pending = 0;
    }
}
