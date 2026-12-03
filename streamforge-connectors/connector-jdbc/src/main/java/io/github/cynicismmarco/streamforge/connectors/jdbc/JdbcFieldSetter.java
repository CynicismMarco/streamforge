package io.github.cynicismmarco.streamforge.connectors.jdbc;

import java.io.Serializable;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * Binds one record to the placeholders of a prepared statement.
 */
@FunctionalInterface
public interface JdbcFieldSetter<T> extends Serializable {

    void set(PreparedStatement statement, T value) throws SQLException;
}
