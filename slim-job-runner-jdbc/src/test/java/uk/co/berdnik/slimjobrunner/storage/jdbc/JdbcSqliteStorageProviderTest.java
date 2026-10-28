package uk.co.berdnik.slimjobrunner.storage.jdbc;

import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.SQLiteDataSource;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.tck.StorageInspector;
import uk.co.berdnik.slimjobrunner.store.tck.StorageProviderContractTest;

/** Runs the storage contract against {@link JdbcStorageProvider} on SQLite database. */
final class JdbcSqliteStorageProviderTest extends StorageProviderContractTest {

    private static final String TABLE = "jobs";

    @TempDir static Path tempDir;

    private static @Nullable DataSource dataSource;

    private final StorageInspector inspector = new JdbcStorageInspector();

    @BeforeAll
    static void createDataSource() {
        final var dataSource = new SQLiteDataSource();
        dataSource.setUrl("jdbc:sqlite:" + tempDir.resolve("jobs.db"));
        dataSource.setBusyTimeout(10_000);
        JdbcSqliteStorageProviderTest.dataSource = dataSource;
        new JdbcStorageProvider(NODE_ID, TABLE, dataSource);
    }

    @Override
    protected StorageProvider createProvider(final String nodeId) {
        return new JdbcStorageProvider(nodeId, TABLE, dataSource());
    }

    @Override
    protected StorageInspector inspector() {
        return inspector;
    }

    private static DataSource dataSource() {
        return Objects.requireNonNull(dataSource);
    }

    @FunctionalInterface
    private interface Binder {
        void bind(PreparedStatement statement) throws SQLException;
    }

    private static final class JdbcStorageInspector implements StorageInspector {

        @Override
        public void clear() {
            execute("DELETE FROM " + TABLE, statement -> {});
        }

        @Override
        public void ageClaim(final String id, final Duration age) {
            execute(
                    "UPDATE " + TABLE + " SET claimed_at = claimed_at - ? WHERE id = ?",
                    statement -> {
                        statement.setLong(1, age.toMillis());
                        statement.setString(2, id);
                    });
        }

        @Override
        public void setScheduledAt(final String id, final Instant scheduledAt) {
            execute(
                    "UPDATE " + TABLE + " SET scheduled_at = ? WHERE id = ?",
                    statement -> {
                        statement.setLong(1, scheduledAt.toEpochMilli());
                        statement.setString(2, id);
                    });
        }

        private static void execute(final String sql, final Binder binder) {
            try (var connection = dataSource().getConnection();
                    var statement = connection.prepareStatement(sql)) {
                binder.bind(statement);
                statement.executeUpdate();
            } catch (final SQLException e) {
                throw new IllegalStateException("failed to execute: " + sql, e);
            }
        }
    }
}
