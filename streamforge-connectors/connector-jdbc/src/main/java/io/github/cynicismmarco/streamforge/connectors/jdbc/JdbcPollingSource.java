package io.github.cynicismmarco.streamforge.connectors.jdbc;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Executes a SQL query once or on a fixed interval.
 *
 * <p>Every poll emits the full result set again, so this source is intended for
 * small dimension or configuration tables. Use a single source parallelism and
 * broadcast the result when joining with a larger stream.</p>
 */
@SuppressWarnings("deprecation")
public final class JdbcPollingSource<T> extends RichSourceFunction<T> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(JdbcPollingSource.class);

    private final String url;
    private final String username;
    private final String password;
    private final String driverClassName;
    private final String sql;
    private final long intervalMs;
    private final int fetchSize;
    private final JdbcRowMapper<T> rowMapper;

    private transient Connection connection;
    private transient PreparedStatement statement;
    private transient volatile boolean running = true;

    JdbcPollingSource(String url, String username, String password, String driverClassName,
                      String sql, long intervalMs, int fetchSize, JdbcRowMapper<T> rowMapper) {
        this.url = url;
        this.username = username;
        this.password = password;
        this.driverClassName = driverClassName;
        this.sql = sql;
        this.intervalMs = intervalMs;
        this.fetchSize = fetchSize;
        this.rowMapper = rowMapper;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        running = true;
        connect();
    }

    @Override
    public void run(SourceContext<T> context) throws Exception {
        do {
            try {
                poll(context);
            } catch (SQLException e) {
                if (!running) {
                    return;
                }
                throw e;
            }
            if (intervalMs <= 0) {
                return;
            }
            try {
                Thread.sleep(intervalMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        } while (running);
    }

    @Override
    public void cancel() {
        running = false;
        closeQuietly();
    }

    @Override
    public void close() {
        running = false;
        closeQuietly();
    }

    private void poll(SourceContext<T> context) throws SQLException {
        ensureConnected();
        statement.setFetchSize(fetchSize);
        try (ResultSet resultSet = statement.executeQuery()) {
            while (running && resultSet.next()) {
                context.collect(rowMapper.map(resultSet));
            }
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
        statement = connection.prepareStatement(sql);
    }

    private void ensureConnected() throws SQLException {
        if (connection == null || connection.isClosed() || statement == null) {
            closeQuietly();
            connect();
        }
    }

    private void closeQuietly() {
        if (statement != null) {
            try {
                statement.close();
            } catch (SQLException e) {
                LOG.debug("Ignoring JDBC source statement close failure", e);
            }
            statement = null;
        }
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException e) {
                LOG.debug("Ignoring JDBC source connection close failure", e);
            }
            connection = null;
        }
    }
}
