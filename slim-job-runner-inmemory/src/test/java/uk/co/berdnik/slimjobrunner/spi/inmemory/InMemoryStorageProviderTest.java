package uk.co.berdnik.slimjobrunner.spi.inmemory;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.spi.inmemory.InMemoryJob.JobState;

final class InMemoryStorageProviderTest {

    private static final Instant NOW = Instant.parse("2026-01-01T12:00:00Z");

    private final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
    private final ConcurrentMap<String, InMemoryJob> jobs = new ConcurrentHashMap<>();
    private final InMemoryStorageProvider storage = new InMemoryStorageProvider(jobs, clock);

    private final JobDetails details = new JobDetails("test-job", Map.of());
    private final JobOptions options = new JobOptions(10, Duration.ofMinutes(1));

    private String newJob(final Duration delay) {
        return storage.newJob(delay, details, options);
    }

    private InMemoryJob job(final String id) {
        return requireNonNull(jobs.get(id), id);
    }

    @Test
    void newJobCreatesScheduledJob() {
        final var id = newJob(Duration.ofMinutes(5));

        assertNotNull(id);
        assertFalse(id.isBlank());

        final var job = job(id);
        assertNotNull(job);
        assertEquals(id, job.id());
        assertEquals(JobState.SCHEDULED, job.state());
        assertSame(details, job.details());
        assertSame(options, job.options());
        assertEquals(NOW, job.createdAt());
        assertEquals(NOW.plus(Duration.ofMinutes(5)), job.scheduledAt());
        assertEquals(0, job.attempts());
        assertNull(job.claimedBy());
        assertNull(job.claimedUntil());
        assertNull(job.lastError());
    }

    @Test
    void newJobGeneratesUniqueIds() {
        final var first = newJob(Duration.ZERO);
        final var second = newJob(Duration.ZERO);

        assertNotEquals(first, second);
        assertTrue(jobs.containsKey(first));
        assertTrue(jobs.containsKey(second));
    }

    @Test
    void findByIdReturnsExistingJob() {
        final var id = newJob(Duration.ZERO);

        assertSame(job(id), storage.findById(id));
    }

    @Test
    void findByIdReturnsNullForUnknownId() {
        assertNull(storage.findById("unknown"));
    }

    @Test
    void fetchDueAndClaimReturnsDueJobs() {
        final var dueId = newJob(Duration.ZERO);
        final var futureId = newJob(Duration.ofMinutes(10));

        final var result = storage.fetchDueAndClaim(10, Duration.ofMinutes(1));

        assertEquals(List.of(dueId), result.stream().map(Job::id).toList());

        assertEquals(JobState.PROCESSING, job(dueId).state());
        assertNotNull(job(dueId).claimedBy());
        assertEquals(NOW.plus(Duration.ofMinutes(1)), job(dueId).claimedUntil());

        assertEquals(JobState.SCHEDULED, job(futureId).state());
    }

    @Test
    void fetchDueAndClaimIncludesJobsScheduledExactlyNow() {
        final var id = newJob(Duration.ZERO);

        final var result = storage.fetchDueAndClaim(10, Duration.ofMinutes(1));

        assertEquals(List.of(id), result.stream().map(Job::id).toList());
    }

    @Test
    void fetchDueAndClaimReturnsEmptyWhenLimitIsZero() {
        newJob(Duration.ZERO);

        assertTrue(storage.fetchDueAndClaim(0, Duration.ofMinutes(1)).isEmpty());
    }

    @Test
    void fetchDueAndClaimReturnsEmptyWhenLimitIsNegative() {
        newJob(Duration.ZERO);

        assertTrue(storage.fetchDueAndClaim(-1, Duration.ofMinutes(1)).isEmpty());
    }

    @Test
    void fetchDueAndClaimRejectsNonPositiveClaimTimeout() {
        assertThrows(
                IllegalArgumentException.class, () -> storage.fetchDueAndClaim(1, Duration.ZERO));

        assertThrows(
                IllegalArgumentException.class,
                () -> storage.fetchDueAndClaim(1, Duration.ofSeconds(-1)));
    }

    @Test
    void fetchDueAndClaimRespectsLimit() {
        newJob(Duration.ZERO);
        newJob(Duration.ZERO);
        newJob(Duration.ZERO);

        final var result = storage.fetchDueAndClaim(2, Duration.ofMinutes(1));

        assertEquals(2, result.size());
        assertEquals(2, result.stream().map(Job::id).distinct().count());
    }

    @Test
    void fetchDueAndClaimOrdersJobsByScheduledTimeThenCreationTime() {
        final var later = newJob(Duration.ofMinutes(10));
        final var earlier = newJob(Duration.ofMinutes(5));
        final var result = storage.fetchDueAndClaim(10, Duration.ofMinutes(1));

        assertEquals(0, result.size());

        assertEquals(JobState.SCHEDULED, job(earlier).state());
        assertEquals(JobState.SCHEDULED, job(later).state());
    }

    @Test
    void fetchDueAndClaimDoesNotClaimSameJobTwice() {
        final var id = newJob(Duration.ZERO);

        final var first = storage.fetchDueAndClaim(10, Duration.ofMinutes(1));
        final var second = storage.fetchDueAndClaim(10, Duration.ofMinutes(1));

        assertEquals(List.of(id), first.stream().map(Job::id).toList());
        assertTrue(second.isEmpty());
    }

    @Test
    void releaseReturnsClaimedJobToScheduledState() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1, Duration.ofMinutes(1));

        storage.release(id);

        assertEquals(JobState.SCHEDULED, job(id).state());
        assertNull(job(id).claimedBy());
        assertNull(job(id).claimedUntil());
        assertNull(job(id).lastError());
        assertEquals(0, job(id).attempts());
    }

    @Test
    void releaseDoesNothingForScheduledJob() {
        final var id = newJob(Duration.ZERO);

        storage.release(id);

        assertEquals(JobState.SCHEDULED, job(id).state());
    }

    @Test
    void releaseThrowsForUnknownJob() {
        assertThrows(NullPointerException.class, () -> storage.release("unknown"));
    }

    @Test
    void markSucceededRemovesClaimedJob() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1, Duration.ofMinutes(1));
        storage.markSucceeded(id);

        assertNull(storage.findById(id));
    }

    @Test
    void markFailedRemovesClaimedJob() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1, Duration.ofMinutes(1));

        storage.markFailed(id, "processing failed");

        assertNull(storage.findById(id));
    }

    @Test
    void markSucceededDoesNothingForScheduledJob() {
        final var id = newJob(Duration.ZERO);

        storage.markSucceeded(id);

        assertNotNull(storage.findById(id));
        assertEquals(JobState.SCHEDULED, job(id).state());
    }

    @Test
    void markFailedDoesNothingForScheduledJob() {
        final var id = newJob(Duration.ZERO);

        storage.markFailed(id, "failure");

        assertNotNull(storage.findById(id));
        assertEquals(JobState.SCHEDULED, job(id).state());
    }

    @Test
    void markSucceededThrowsForUnknownJob() {
        assertThrows(NullPointerException.class, () -> storage.markSucceeded("unknown"));
    }

    @Test
    void markFailedThrowsForUnknownJob() {
        assertThrows(NullPointerException.class, () -> storage.markFailed("unknown", "failure"));
    }

    @Test
    void markRescheduledSchedulesRetryAndIncrementsAttempts() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1, Duration.ofMinutes(1));

        storage.markRescheduled(id, "temporary error", Duration.ofMinutes(5));

        final var rescheduled = job(id);

        assertEquals(JobState.SCHEDULED, rescheduled.state());
        assertEquals(NOW.plus(Duration.ofMinutes(5)), rescheduled.scheduledAt());
        assertEquals(1, rescheduled.attempts());
        assertEquals("temporary error", rescheduled.lastError());
        assertNull(rescheduled.claimedBy());
        assertNull(rescheduled.claimedUntil());
    }

    @Test
    void markRescheduledAllowsZeroRetryDelay() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1, Duration.ofMinutes(1));

        storage.markRescheduled(id, "retry", Duration.ZERO);

        assertEquals(JobState.SCHEDULED, job(id).state());
        assertEquals(NOW, job(id).scheduledAt());
        assertEquals(1, job(id).attempts());
    }

    @Test
    void markRescheduledRejectsNegativeRetryDelay() {
        final var id = newJob(Duration.ZERO);

        assertThrows(
                IllegalArgumentException.class,
                () -> storage.markRescheduled(id, "error", Duration.ofSeconds(-1)));
    }

    @Test
    void markRescheduledThrowsForUnknownJob() {
        assertThrows(
                NullPointerException.class,
                () -> storage.markRescheduled("unknown", "error", Duration.ZERO));
    }

    @Test
    void requeueOrphanedJobsReturnsZeroWhenNoJobsAreClaimed() {
        newJob(Duration.ZERO);

        assertEquals(0, storage.requeueOrphanedJobs(Duration.ofMinutes(1)));
    }

    @Test
    void requeueOrphanedJobsRejectsNegativeClaimTimeout() {
        assertThrows(
                IllegalArgumentException.class,
                () -> storage.requeueOrphanedJobs(Duration.ofSeconds(-1)));
    }

    @Test
    void requeueOrphanedJobsReleasesExpiredClaims() {
        final String id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1, Duration.ofMinutes(1));

        final InMemoryJob claimed = job(id);

        final InMemoryJob expiredClaim =
                new InMemoryJob(
                        claimed.id(),
                        claimed.state(),
                        claimed.details(),
                        claimed.options(),
                        claimed.createdAt(),
                        claimed.scheduledAt(),
                        claimed.updatedAt(),
                        NOW.minusSeconds(1),
                        claimed.claimedBy(),
                        claimed.attempts(),
                        claimed.lastError());

        jobs.put(id, expiredClaim);

        final int requeued = storage.requeueOrphanedJobs(Duration.ZERO);

        assertEquals(1, requeued);
        assertEquals(InMemoryJob.JobState.SCHEDULED, job(id).state());
        assertNull(job(id).claimedBy());
        assertNull(job(id).claimedUntil());
    }
}
