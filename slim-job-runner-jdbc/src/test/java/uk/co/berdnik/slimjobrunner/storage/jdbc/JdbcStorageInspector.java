package uk.co.berdnik.slimjobrunner.storage.jdbc;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import javax.sql.DataSource;
import uk.co.berdnik.slimjobrunner.store.tck.StorageInspector;

/** Inspects and manipulates the jobs table of a JDBC storage directly. */
final class JdbcStorageInspector implements StorageInspector {

    private final DataSource dataSource;
    private final String table;

    JdbcStorageInspector(final DataSource dataSource, final String table) {
        this.dataSource = dataSource;
        this.table = table;
    }

    @Override
    public void clear() {
        execute("DELETE FROM %s".formatted(table), statement -> {});
    }

    @Override
    public void ageClaim(final String id, final Duration age) {
        execute(
                "UPDATE %s SET claimed_at = claimed_at - ?, claimed_until = claimed_until - ?"
                                .formatted(table)
                        + " WHERE id = ?",
                statement -> {
                    statement.setLong(1, age.toMillis());
                    statement.setLong(2, age.toMillis());
                    statement.setLong(3, Long.parseLong(id));
                });
    }

    @Override
    public void setScheduledAt(final String id, final Instant scheduledAt) {
        execute(
                "UPDATE %s SET scheduled_at = ? WHERE id = ?".formatted(table),
                statement -> {
                    statement.setLong(1, scheduledAt.toEpochMilli());
                    statement.setLong(2, Long.parseLong(id));
                });
    }

    private void execute(final String sql, final Binder binder) {
        try (var connection = dataSource.getConnection();
                var statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            statement.executeUpdate();
        } catch (final SQLException e) {
            throw new IllegalStateException("failed to execute: " + sql, e);
        }
    }

    @FunctionalInterface
    private interface Binder {
        void bind(PreparedStatement statement) throws SQLException;
    }
}
