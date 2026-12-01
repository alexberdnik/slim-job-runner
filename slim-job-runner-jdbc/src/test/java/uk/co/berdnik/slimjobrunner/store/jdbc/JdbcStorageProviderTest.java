package uk.co.berdnik.slimjobrunner.store.jdbc;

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
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.spi.StorageException;

final class JdbcStorageProviderTest {

    @Test
    void initWrapsConnectionFailureInStorageException() throws SQLException {
        final var dataSource = mock(DataSource.class);
        when(dataSource.getConnection()).thenThrow(new SQLException("unavailable"));

        final var provider = new JdbcStorageProvider("node", dataSource, Dialect.sqlite("jobs"));
        final var exception = assertThrows(StorageException.class, provider::init);

        assertInstanceOf(SQLException.class, requireNonNull(exception.getCause()));
    }

    @Test
    void wrapsExecutionConnectionFailureInStorageException() throws SQLException {
        final var dataSource = mock(DataSource.class);
        when(dataSource.getConnection()).thenThrow(new SQLException("gone"));

        final var provider = new JdbcStorageProvider("node", dataSource, Dialect.sqlite("jobs"));
        final var exception =
                assertThrows(StorageException.class, () -> provider.markSucceeded("1"));

        assertInstanceOf(SQLException.class, requireNonNull(exception.getCause()));
    }

    @Test
    void suppressesRollbackFailureAndRethrowsOriginalException() throws SQLException {
        final var dataSource = mock(DataSource.class);
        final var connection = mock(Connection.class);
        final var statement = mock(PreparedStatement.class);
        when(dataSource.getConnection()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeUpdate()).thenReturn(0);
        doThrow(new SQLException("rollback failed")).when(connection).rollback();

        final var provider = new JdbcStorageProvider("node", dataSource, Dialect.sqlite("jobs"));
        final var exception =
                assertThrows(StorageException.class, () -> provider.markSucceeded("1"));

        assertEquals(1, exception.getSuppressed().length);
        assertInstanceOf(SQLException.class, exception.getSuppressed()[0]);
    }
}
