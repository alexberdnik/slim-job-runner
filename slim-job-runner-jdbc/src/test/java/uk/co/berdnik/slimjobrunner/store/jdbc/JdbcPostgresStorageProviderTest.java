package uk.co.berdnik.slimjobrunner.store.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.tck.StorageInspector;
import uk.co.berdnik.slimjobrunner.store.tck.StorageProviderContractTest;

/** Runs the storage contract against {@link JdbcStorageProvider} on an embedded PostgreSQL. */
final class JdbcPostgresStorageProviderTest extends StorageProviderContractTest {

    private static final String TABLE = "jobs";

    private static @Nullable EmbeddedPostgres postgres;
    private static @Nullable DataSource dataSource;
    private static @Nullable StorageInspector inspector;

    @BeforeAll
    static void startPostgres() throws IOException {
        postgres = EmbeddedPostgres.start();
        final var dataSource = postgres.getPostgresDatabase();
        JdbcPostgresStorageProviderTest.dataSource = dataSource;
        inspector = new JdbcStorageInspector(dataSource, TABLE);
        new JdbcStorageProvider(NODE_ID, dataSource, new PostgresDialect(TABLE)).init();
    }

    @AfterAll
    static void stopPostgres() throws IOException {
        if (postgres != null) {
            postgres.close();
        }
    }

    @Override
    protected StorageProvider createProvider(final String nodeId) {
        final var provider =
                new JdbcStorageProvider(nodeId, dataSource(), new PostgresDialect(TABLE));
        provider.init();
        return provider;
    }

    /**
     * Concurrent claims exclude each other only because of {@code FOR UPDATE SKIP LOCKED}; without
     * it every node would claim every due job.
     */
    @Test
    void concurrentClaimsHandOutEachJobExactlyOnce() throws Exception {
        final var provider = createProvider(NODE_ID);
        final var options = new JobOptions(3, Duration.ofMinutes(1));
        final var expected = new HashSet<String>();
        for (int i = 0; i < 50; i++) {
            expected.add(provider.newJob(Duration.ZERO, new JobDetails("type", Map.of()), options));
        }

        final var start = new CountDownLatch(1);
        final var pool = Executors.newFixedThreadPool(4);
        final var futures = new ArrayList<Future<List<Job>>>();
        try {
            for (int i = 0; i < 4; i++) {
                futures.add(
                        pool.submit(() -> {
                            start.await();
                            return provider.fetchDueAndClaim(50);
                        }));
            }
            start.countDown();
            final var claimed = new ArrayList<String>();
            for (final var future : futures) {
                claimed.addAll(future.get().stream().map(Job::id).toList());
            }
            assertEquals(expected.size(), claimed.size(), "no job is claimed twice");
            assertEquals(expected, Set.copyOf(claimed));
        } finally {
            pool.shutdownNow();
        }
    }

    @Override
    protected StorageInspector inspector() {
        return Objects.requireNonNull(inspector);
    }

    private static DataSource dataSource() {
        return Objects.requireNonNull(dataSource);
    }
}
