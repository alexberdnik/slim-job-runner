package uk.co.berdnik.slimjobrunner.store.inmemory;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.inmemory.InMemoryStorageProvider.StoredJob;
import uk.co.berdnik.slimjobrunner.store.tck.StorageInspector;
import uk.co.berdnik.slimjobrunner.store.tck.StorageProviderContractTest;

/** Runs the storage contract against {@link InMemoryStorageProvider}. */
final class InMemoryStorageProviderTest extends StorageProviderContractTest {

    private final ConcurrentMap<String, StoredJob> jobs = new ConcurrentHashMap<>();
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
    void schedulesJobAtClockTimePlusDelay() {
        final var now = Instant.parse("2026-01-01T12:00:00Z");
        final var storage =
                new InMemoryStorageProvider("node", jobs, Clock.fixed(now, ZoneOffset.UTC));

        final var id = storage.newJob(Duration.ofMinutes(5), details(), options());

        assertEquals(now.plus(Duration.ofMinutes(5)), requireNonNull(jobs.get(id)).scheduledAt());
    }

    @Test
    void defaultConstructorCreatesUsableStorage() {
        final var storage = new InMemoryStorageProvider();

        storage.newJob(Duration.ZERO, details(), options());

        assertEquals(1, storage.fetchDueAndClaim(10).size());
    }

    @Test
    void finishedJobsAreRemovedAndRequeuedJobsKept() {
        final var succeeded = newJob(Duration.ZERO);
        final var failed = newJob(Duration.ZERO);
        final var requeued = newJob(Duration.ZERO);
        final var exhausted =
                storage()
                        .newJob(Duration.ZERO, details(), new JobOptions(0, Duration.ofMinutes(1)));
        storage().fetchDueAndClaim(10);
        storage().markSucceeded(succeeded);
        storage().markFailed(failed, "failure");
        expireClaim(requeued);
        expireClaim(exhausted);

        assertEquals(2, storage().requeueOrphanedJobs());

        assertEquals(Set.of(requeued), jobs.keySet());
    }

    @Test
    void fetchDoesNotReportJobWhenCasLoses() {
        final var map = spy(new ConcurrentHashMap<String, StoredJob>());
        final var storage = new InMemoryStorageProvider("node", map, Clock.systemUTC());
        final var id = storage.newJob(Duration.ZERO, details(), options());
        doReturn(false).when(map).replace(eq(id), any(StoredJob.class), any(StoredJob.class));

        assertTrue(storage.fetchDueAndClaim(10).isEmpty());
    }

    @Test
    void requeueDoesNotCountJobWhenCasLoses() {
        final var map = spy(new ConcurrentHashMap<String, StoredJob>());
        final var storage = new InMemoryStorageProvider("node", map, Clock.systemUTC());
        final var id = storage.newJob(Duration.ZERO, details(), options());
        storage.fetchDueAndClaim(10);
        map.computeIfPresent(id, (key, job) -> withClaimedUntil(job, Instant.EPOCH));
        doReturn(false).when(map).replace(eq(id), any(StoredJob.class), any(StoredJob.class));

        assertEquals(0, storage.requeueOrphanedJobs());
    }

    private static StoredJob withClaimedUntil(final StoredJob job, final Instant claimedUntil) {
        return new StoredJob(
                job.id(),
                job.details(),
                job.options(),
                job.scheduledAt(),
                job.claimedBy(),
                claimedUntil,
                job.attempts());
    }

    // -------------------------------------------------------------- inspector

    private final class MapStorageInspector implements StorageInspector {

        @Override
        public void clear() {
            jobs.clear();
        }

        @Override
        public void ageClaim(final String id, final Duration age) {
            final var now = Instant.now();
            jobs.computeIfPresent(
                    id,
                    (key, job) ->
                            withClaimedUntil(job, now.plus(job.options().maxTimeout()).minus(age)));
        }

        @Override
        public void setScheduledAt(final String id, final Instant scheduledAt) {
            jobs.computeIfPresent(
                    id,
                    (key, job) ->
                            new StoredJob(
                                    job.id(),
                                    job.details(),
                                    job.options(),
                                    scheduledAt,
                                    job.claimedBy(),
                                    job.claimedUntil(),
                                    job.attempts()));
        }
    }
}
