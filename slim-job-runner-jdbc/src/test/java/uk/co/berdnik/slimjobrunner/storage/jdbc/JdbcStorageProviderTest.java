package uk.co.berdnik.slimjobrunner.storage.jdbc;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.spi.StorageException;

final class JdbcStorageProviderTest {

    @Test
    void wrapsSchemaConnectionFailureInStorageException() throws SQLException {
        final var dataSource = mock(DataSource.class);
        when(dataSource.getConnection()).thenThrow(new SQLException("unavailable"));

        final var exception =
                assertThrows(
                        StorageException.class,
                        () ->
                                new JdbcStorageProvider(
                                        "node", dataSource, new SqliteDialect("jobs")));

        assertInstanceOf(SQLException.class, requireNonNull(exception.getCause()));
    }

    @Test
    void wrapsExecutionConnectionFailureInStorageException() throws SQLException {
        final var dataSource = mock(DataSource.class);
        final var schemaConnection = mock(Connection.class);
        final var schemaStatement = mock(Statement.class);
        when(dataSource.getConnection())
                .thenReturn(schemaConnection)
                .thenThrow(new SQLException("gone"));
        when(schemaConnection.createStatement()).thenReturn(schemaStatement);

        final var provider = new JdbcStorageProvider("node", dataSource, new SqliteDialect("jobs"));
        final var exception = assertThrows(StorageException.class, () -> provider.release("1"));

        assertInstanceOf(SQLException.class, requireNonNull(exception.getCause()));
    }

    @Test
    void suppressesRollbackFailureAndRethrowsOriginalException() throws SQLException {
        final var dataSource = mock(DataSource.class);
        final var schemaConnection = mock(Connection.class);
        final var schemaStatement = mock(Statement.class);
        final var connection = mock(Connection.class);
        final var statement = mock(PreparedStatement.class);
        when(dataSource.getConnection()).thenReturn(schemaConnection, connection);
        when(schemaConnection.createStatement()).thenReturn(schemaStatement);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeUpdate()).thenReturn(0);
        doThrow(new SQLException("rollback failed")).when(connection).rollback();

        final var provider = new JdbcStorageProvider("node", dataSource, new SqliteDialect("jobs"));
        final var exception = assertThrows(StorageException.class, () -> provider.release("1"));

        assertEquals(1, exception.getSuppressed().length);
        assertInstanceOf(SQLException.class, exception.getSuppressed()[0]);
    }
}
