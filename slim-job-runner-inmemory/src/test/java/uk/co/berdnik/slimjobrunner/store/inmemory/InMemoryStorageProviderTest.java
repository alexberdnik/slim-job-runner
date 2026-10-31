package uk.co.berdnik.slimjobrunner.store.inmemory;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.tck.StorageInspector;
import uk.co.berdnik.slimjobrunner.store.tck.StorageProviderContractTest;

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

        storage.newJob(Duration.ZERO, details(), options());

        assertEquals(1, storage.fetchDueAndClaim(10).size());
    }

    @Test
    void fetchDoesNotReportJobWhenCasLoses() {
        final var map = spy(new ConcurrentHashMap<String, InMemoryJob>());
        final var storage = new InMemoryStorageProvider("node", map, Clock.systemUTC());
        final var id = storage.newJob(Duration.ZERO, details(), options());
        doReturn(false).when(map).replace(eq(id), any(InMemoryJob.class), any(InMemoryJob.class));

        assertTrue(storage.fetchDueAndClaim(10).isEmpty());
    }

    @Test
    void requeueDoesNotCountJobWhenCasLoses() {
        final var map = spy(new ConcurrentHashMap<String, InMemoryJob>());
        final var storage = new InMemoryStorageProvider("node", map, Clock.systemUTC());
        final var id = storage.newJob(Duration.ZERO, details(), options());
        storage.fetchDueAndClaim(10);
        final var claimed = requireNonNull(map.get(id));
        map.put(
                id,
                new InMemoryJob(
                        claimed.id(),
                        claimed.state(),
                        claimed.details(),
                        claimed.options(),
                        claimed.createdAt(),
                        claimed.scheduledAt(),
                        claimed.updatedAt(),
                        Instant.EPOCH,
                        claimed.claimedBy(),
                        claimed.attempts(),
                        claimed.lastError()));
        doReturn(false).when(map).replace(eq(id), any(InMemoryJob.class), any(InMemoryJob.class));

        assertEquals(0, storage.requeueOrphanedJobs());
    }

    @Test
    void doesNotRequeueProcessingJobWithoutDeadline() {
        final var map = new ConcurrentHashMap<String, InMemoryJob>();
        final var storage = new InMemoryStorageProvider("node", map, Clock.systemUTC());
        map.put(
                "job",
                new InMemoryJob(
                        "job",
                        InMemoryJob.JobState.PROCESSING,
                        details(),
                        options(),
                        Instant.EPOCH,
                        Instant.EPOCH,
                        Instant.EPOCH,
                        null,
                        "node",
                        0,
                        null));

        assertEquals(0, storage.requeueOrphanedJobs());
    }

    @Test
    void terminalStatesAreSucceededAndFailed() {
        assertTrue(InMemoryJob.JobState.SUCCEEDED.isTerminal());
        assertTrue(InMemoryJob.JobState.FAILED.isTerminal());
        assertFalse(InMemoryJob.JobState.PROCESSING.isTerminal());
        assertFalse(InMemoryJob.JobState.SCHEDULED.isTerminal());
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
                            new InMemoryJob(
                                    job.id(),
                                    job.state(),
                                    job.details(),
                                    job.options(),
                                    job.createdAt(),
                                    job.scheduledAt(),
                                    job.updatedAt(),
                                    now.plus(job.options().maxTimeout()).minus(age),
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
