package uk.co.berdnik.slimjobrunner.storage.jdbc;

import java.nio.file.Path;
import java.util.Objects;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.SQLiteDataSource;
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
        new JdbcStorageProvider(NODE_ID, TABLE, dataSource);
    }

    @Override
    protected StorageProvider createProvider(final String nodeId) {
        return new JdbcStorageProvider(nodeId, TABLE, dataSource());
    }

    @Override
    protected StorageInspector inspector() {
        return Objects.requireNonNull(inspector);
    }

    private static DataSource dataSource() {
        return Objects.requireNonNull(dataSource);
    }
}
