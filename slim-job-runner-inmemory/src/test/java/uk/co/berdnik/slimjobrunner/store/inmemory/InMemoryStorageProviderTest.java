package uk.co.berdnik.slimjobrunner.store.inmemory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.tck.StorageInspector;
import uk.co.berdnik.slimjobrunner.store.tck.StorageProviderContractTest;
import uk.co.berdnik.slimjobrunner.store.tck.StoredJob;

/** Runs the storage contract against {@link InMemoryStorageProvider}. */
final class InMemoryStorageProviderTest extends StorageProviderContractTest {

    private final ConcurrentMap<String, InMemoryJob> jobs = new ConcurrentHashMap<>();
    private final StorageInspector inspector = new MapStorageInspector();

    @Override
    protected StorageProvider createProvider(final String nodeId) {
        return new InMemoryStorageProvider(nodeId, jobs, Clock.systemUTC());
    }

    @Override
    protected StorageInspector inspector() {
        return inspector;
    }

    // ------------------------------------------------- in-memory specific tests

    @Test
    void fixedClockSchedulesJobAtExactTime() {
        final var now = Instant.parse("2026-01-01T12:00:00Z");
        final var fixedJobs = new ConcurrentHashMap<String, InMemoryJob>();
        final var storage =
                new InMemoryStorageProvider(
                        "fixed-node", fixedJobs, Clock.fixed(now, ZoneOffset.UTC));

        final var id = storage.newJob(Duration.ofMinutes(5), details(), options());

        final var job = fixedJobs.get(id);
        assertNotNull(job);
        assertEquals(InMemoryJob.JobState.SCHEDULED, job.state());
        assertEquals(now, job.createdAt());
        assertEquals(now, job.updatedAt());
        assertEquals(now.plus(Duration.ofMinutes(5)), job.scheduledAt());
        assertNull(job.claimedBy());
        assertNull(job.claimedUntil());
        assertNull(job.lastError());
        assertEquals(0, job.attempts());
    }

    @Test
    void defaultConstructorCreatesUsableStorage() {
        final var storage = new InMemoryStorageProvider();

        final var id = storage.newJob(Duration.ZERO, details(), options());

        assertNotNull(storage.findById(id));
    }

    // -------------------------------------------------------------- inspector

    private static StoredJob snapshot(final InMemoryJob job) {
        return new StoredJob(
                job.id(),
                StoredJob.State.valueOf(job.state().name()),
                job.createdAt(),
                job.scheduledAt(),
                job.claimedUntil(),
                job.claimedBy(),
                job.attempts(),
                job.lastError());
    }

    private final class MapStorageInspector implements StorageInspector {

        @Override
        public @Nullable StoredJob find(final String id) {
            final var job = jobs.get(id);
            return job == null ? null : snapshot(job);
        }

        @Override
        public List<StoredJob> findAll() {
            return jobs.values().stream().map(InMemoryStorageProviderTest::snapshot).toList();
        }

        @Override
        public void clear() {
            jobs.clear();
        }

        @Override
        public void expireClaim(final String id, final Instant expiredAt) {
            jobs.computeIfPresent(
                    id,
                    (key, job) ->
                            new InMemoryJob(
                                    job.id(),
                                    job.state(),
                                    job.details(),
                                    job.options(),
                                    job.createdAt(),
                                    job.scheduledAt(),
                                    job.updatedAt(),
                                    expiredAt,
                                    job.claimedBy(),
                                    job.attempts(),
                                    job.lastError()));
        }

        @Override
        public void setScheduledAt(final String id, final Instant scheduledAt) {
            jobs.computeIfPresent(
                    id,
                    (key, job) ->
                            new InMemoryJob(
                                    job.id(),
                                    job.state(),
                                    job.details(),
                                    job.options(),
                                    job.createdAt(),
                                    scheduledAt,
                                    job.updatedAt(),
                                    job.claimedUntil(),
                                    job.claimedBy(),
                                    job.attempts(),
                                    job.lastError()));
        }
    }
}
