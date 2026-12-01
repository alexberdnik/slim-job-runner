package uk.co.berdnik.slimjobrunner.store.jdbc;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.SQLiteDataSource;
import uk.co.berdnik.slimjobrunner.core.spi.StorageException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.tck.StorageInspector;
import uk.co.berdnik.slimjobrunner.store.tck.StorageProviderContractTest;

/** Runs the storage contract against {@link JdbcStorageProvider} on a SQLite database. */
final class JdbcSqliteStorageProviderTest extends StorageProviderContractTest {

    private static final String TABLE = "jobs";

    @TempDir static Path tempDir;

    private static @Nullable DataSource dataSource;
    private static @Nullable StorageInspector inspector;

    @BeforeAll
    static void createDataSource() {
        final var dataSource = new SQLiteDataSource();
        dataSource.setUrl("jdbc:sqlite:" + tempDir.resolve("jobs.db"));
        dataSource.setBusyTimeout(10_000);
        JdbcSqliteStorageProviderTest.dataSource = dataSource;
        inspector = new JdbcStorageInspector(dataSource, TABLE);
        new JdbcStorageProvider(NODE_ID, dataSource, Dialect.sqlite(TABLE)).init();
    }

    @Override
    protected StorageProvider createProvider(final String nodeId) {
        final var provider = new JdbcStorageProvider(nodeId, dataSource(), Dialect.sqlite(TABLE));
        provider.init();
        return provider;
    }

    @Override
    protected StorageInspector inspector() {
        return Objects.requireNonNull(inspector);
    }

    @Test
    void rejectsMalformedJobId() {
        assertThrows(StorageException.class, () -> storage().markSucceeded("not-a-number"));
    }

    @Test
    void claimedJobCarriesItsClaimDeadline() {
        final var id = storage().newJob(Duration.ZERO, details(), options());
        final var before = Instant.now();
        final var claimed = storage().fetchDueAndClaim(10).getFirst();
        final var after = Instant.now();

        assertEquals(id, claimed.id());
        final var job = assertInstanceOf(JdbcJob.class, claimed);
        assertRecent(
                before.plus(MAX_TIMEOUT),
                after.plus(MAX_TIMEOUT),
                requireNonNull(job.claimedUntil()));
    }

    @Test
    void reportsCorruptStoredParams() throws SQLException {
        insertRawScheduledJob("not json");

        assertThrows(StorageException.class, () -> storage().fetchDueAndClaim(10));
    }

    @Test
    void reportsStoredParamsThatAreNotAnObject() throws SQLException {
        insertRawScheduledJob("\"text\"");

        assertThrows(StorageException.class, () -> storage().fetchDueAndClaim(10));
    }

    private static void insertRawScheduledJob(final String params) throws SQLException {
        final var sql =
                """
                INSERT INTO jobs (
                    state, type, params, max_retries, max_timeout_ms,
                    created_at, scheduled_at, updated_at, attempts)
                VALUES ('SCHEDULED', 'raw', ?, 10, 60000, 0, 0, 0, 0)\
                """;
        try (var connection = dataSource().getConnection();
                var statement = connection.prepareStatement(sql)) {
            statement.setString(1, params);
            statement.executeUpdate();
        }
    }

    private static DataSource dataSource() {
        return Objects.requireNonNull(dataSource);
    }
}
