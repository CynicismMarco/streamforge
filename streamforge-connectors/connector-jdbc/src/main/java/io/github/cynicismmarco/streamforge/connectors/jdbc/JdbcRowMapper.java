package io.github.cynicismmarco.streamforge.connectors.jdbc;

import java.io.Serializable;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Maps the current row of a {@link ResultSet} to a stream record.
 */
@FunctionalInterface
public interface JdbcRowMapper<T> extends Serializable {

    T map(ResultSet resultSet) throws SQLException;
}
