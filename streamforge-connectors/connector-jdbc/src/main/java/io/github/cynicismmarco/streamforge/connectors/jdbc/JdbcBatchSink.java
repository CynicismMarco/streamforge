package io.github.cynicismmarco.streamforge.connectors.jdbc;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Batched JDBC sink with checkpoint-triggered flushes and bounded retries.
 *
 * <p>Checkpointing flushes the current batch before the checkpoint completes, which
 * gives at-least-once semantics together with Flink's replayable sources.</p>
 */
public final class JdbcBatchSink<T> extends RichSinkFunction<T> implements CheckpointedFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(JdbcBatchSink.class);

    private final String url;
    private final String username;
    private final String password;
    private final String driverClassName;
    private final String sql;
    private final int batchSize;
    private final long batchIntervalMs;
    private final int maxRetries;
    private final JdbcFieldSetter<T> fieldSetter;

    private transient Connection connection;
    private transient PreparedStatement statement;
    private transient List<T> buffer;
    private transient long lastFlushAt;

    JdbcBatchSink(String url, String username, String password, String driverClassName,
                  String sql, int batchSize, long batchIntervalMs, int maxRetries,
                  JdbcFieldSetter<T> fieldSetter) {
        this.url = url;
        this.username = username;
        this.password = password;
        this.driverClassName = driverClassName;
        this.sql = sql;
        this.batchSize = batchSize;
        this.batchIntervalMs = batchIntervalMs;
        this.maxRetries = maxRetries;
        this.fieldSetter = fieldSetter;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        buffer = new ArrayList<>();
        connect();
    }

    @Override
    public void invoke(T value, Context context) throws Exception {
        ensureConnected();
        buffer.add(value);
        if (buffer.size() >= batchSize
                || System.currentTimeMillis() - lastFlushAt >= batchIntervalMs) {
            flush();
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        flush();
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // stateless sink
    }

    @Override
    public void close() throws Exception {
        Exception failure = null;
        try {
            flush();
        } catch (Exception e) {
            failure = e;
        }
        closeQuietly();
        if (failure != null) {
            throw failure;
        }
    }

    private void connect() throws SQLException {
        if (driverClassName != null && !driverClassName.isBlank()) {
            try {
                Class.forName(driverClassName);
            } catch (ClassNotFoundException e) {
                throw new SQLException("JDBC driver not found: " + driverClassName, e);
            }
        }
        connection = username == null || username.isBlank()
                ? DriverManager.getConnection(url)
                : DriverManager.getConnection(url, username, password);
        connection.setAutoCommit(false);
        statement = connection.prepareStatement(sql);
        lastFlushAt = System.currentTimeMillis();
    }

    private void ensureConnected() throws SQLException {
        if (connection == null || connection.isClosed() || statement == null) {
            closeQuietly();
            connect();
        }
    }

    private void flush() throws SQLException {
        if (buffer == null || buffer.isEmpty()) {
            return;
        }
        SQLException lastFailure = null;
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            try {
                ensureConnected();
                statement.clearBatch();
                for (T value : buffer) {
                    fieldSetter.set(statement, value);
                    statement.addBatch();
                }
                statement.executeBatch();
                connection.commit();
                buffer.clear();
                lastFlushAt = System.currentTimeMillis();
                return;
            } catch (SQLException e) {
                lastFailure = e;
                rollbackQuietly();
                closeQuietly();
                LOG.warn("JDBC batch failed (attempt {} of {}): {}",
                        attempt + 1, maxRetries + 1, e.getMessage());
            }
        }
        throw new SQLException(
                "JDBC batch failed after " + (maxRetries + 1) + " attempts", lastFailure);
    }

    private void rollbackQuietly() {
        if (connection != null) {
            try {
                connection.rollback();
            } catch (SQLException e) {
                LOG.debug("Ignoring rollback failure", e);
            }
        }
    }

    private void closeQuietly() {
        if (statement != null) {
            try {
                statement.close();
            } catch (SQLException e) {
                LOG.debug("Ignoring statement close failure", e);
            }
            statement = null;
        }
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException e) {
                LOG.debug("Ignoring connection close failure", e);
            }
            connection = null;
        }
    }
}
