package uk.co.berdnik.slimjobrunner.store.tck;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.spi.StorageException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.tck.StoredJob.State;

/**
 * Contract every {@link StorageProvider} implementation must satisfy.
 *
 * <p>Subclasses supply the provider under test through {@link #createProvider(String)} and the
 * storage specific inspector through {@link #inspector()}; the suite creates a fresh provider for
 * every test and clears the storage beforehand.
 *
 * <p>The contract, in short:
 *
 * <ul>
 *   <li>{@code newJob} stores a due-dated {@code SCHEDULED} job with zero attempts.
 *   <li>{@code fetchDueAndClaim} claims at most {@code limit} due jobs, oldest {@code scheduledAt}
 *       first, marking them {@code PROCESSING} for this node until {@code now + maxTimeout}; a
 *       claimed job is never handed out twice.
 *   <li>{@code release} puts a job claimed by this node back to {@code SCHEDULED} without counting
 *       an attempt.
 *   <li>{@code markSucceeded} / {@code markFailed} finish a job from {@code SCHEDULED} or {@code
 *       PROCESSING} (regardless of the claim owner and of an expired claim), count the attempt and
 *       keep the job readable, but never claimable again.
 *   <li>{@code markRescheduled} re-schedules a job claimed by this node at {@code now + delay},
 *       counts the attempt and records the error; a negative delay is rejected.
 *   <li>{@code requeueOrphanedJobs} handles {@code PROCESSING} jobs with an expired claim: with
 *       retries left they are re-queued due now, otherwise they fail; both count an attempt and
 *       record an error. Live claims are left alone.
 *   <li>Operations on an unknown job, or on a job in the wrong state, fail with {@link
 *       StorageException} and leave the stored job untouched.
 * </ul>
 */
public abstract class StorageProviderContractTest {

    /** Node id of the provider under test. */
    protected static final String NODE_ID = "test-node";

    /** Node id of a second provider, used for cross node checks. */
    protected static final String OTHER_NODE_ID = "other-node";

    /** Maximum processing time of the jobs created by these tests. */
    protected static final Duration MAX_TIMEOUT = Duration.ofMinutes(1);

    /** A syntactically valid id that no provider generates. */
    private static final String UNKNOWN_ID = "000000000000000000000000";

    private static final int CLAIM_LIMIT = 10;

    private @Nullable StorageProvider storage;

    /**
     * Creates the storage provider under test.
     *
     * @param nodeId node id the provider claims jobs for.
     * @return a provider backed by the storage the {@link #inspector()} inspects.
     */
    protected abstract StorageProvider createProvider(String nodeId);

    /**
     * Inspector for the storage behind the providers created by {@link #createProvider(String)}.
     */
    protected abstract StorageInspector inspector();

    /** Tolerance used when comparing stored timestamps with the test clock. */
    protected Duration clockTolerance() {
        return Duration.ofSeconds(2);
    }

    @BeforeEach
    void setUpStorage() {
        inspector().clear();
        storage = createProvider(NODE_ID);
    }

    // ------------------------------------------------------------------ newJob

    @Test
    void newJobSchedulesJob() {
        final var before = Instant.now();
        final var id = storage().newJob(Duration.ofMinutes(5), details(), options());
        final var after = Instant.now();

        assertNotNull(id);
        assertFalse(id.isBlank());

        final var job = storedJob(id);
        assertEquals(State.SCHEDULED, job.state());
        assertEquals(0, job.attempts());
        assertNull(job.claimedBy());
        assertNull(job.claimedUntil());
        assertNull(job.lastError());
        assertRecent(before, after, job.createdAt());
        assertNear(before.plus(Duration.ofMinutes(5)), job.scheduledAt());
    }

    @Test
    void newJobWithoutDelayIsDueImmediately() {
        final var before = Instant.now();
        final var id = newJob(Duration.ZERO);

        assertNear(before, storedJob(id).scheduledAt());
        assertEquals(List.of(id), claimedIds());
    }

    @Test
    void newJobGeneratesUniqueIds() {
        final var first = newJob(Duration.ZERO);
        final var second = newJob(Duration.ZERO);

        assertNotEquals(first, second);
        assertEquals(2, inspector().findAll().size());
    }

    // --------------------------------------------------------------- findById

    @Test
    void findByIdReturnsQueuedJob() {
        final var id = newJob(Duration.ZERO);

        final var job = storage().findById(id);

        assertNotNull(job);
        assertEquals(id, job.id());
        assertEquals(details().type(), job.details().type());
        assertEquals(details().params(), job.details().params());
        assertEquals(options().maxRetries(), job.options().maxRetries());
        assertEquals(options().maxTimeout(), job.options().maxTimeout());
        assertEquals(0, job.attempts());
    }

    @Test
    void findByIdReturnsNullForUnknownId() {
        assertNull(storage().findById(UNKNOWN_ID));
    }

    @Test
    void findByIdReturnsNullForMalformedId() {
        assertNull(storage().findById("not-a-job-id"));
    }

    // ------------------------------------------------------- fetchDueAndClaim

    @Test
    void fetchDueAndClaimClaimsDueJob() {
        final var id = newJob(Duration.ZERO);
        final var before = Instant.now();

        final var claimed = storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertEquals(List.of(id), claimed.stream().map(Job::id).toList());

        final var job = storedJob(id);
        assertEquals(State.PROCESSING, job.state());
        assertEquals(NODE_ID, job.claimedBy());
        assertEquals(0, job.attempts());
        assertNull(job.lastError());
        assertNotNull(job.scheduledAt(), "a claimed job keeps its scheduled time");
        assertNear(before.plus(MAX_TIMEOUT), job.claimedUntil());
    }

    @Test
    void fetchDueAndClaimUsesJobMaxTimeout() {
        final var timeout = Duration.ofMinutes(5);
        final var id = storage().newJob(Duration.ZERO, details(), new JobOptions(10, timeout));
        final var before = Instant.now();

        storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertNear(before.plus(timeout), storedJob(id).claimedUntil());
    }

    @Test
    void fetchDueAndClaimSkipsJobsThatAreNotDue() {
        final var id = newJob(Duration.ofMinutes(10));

        assertTrue(storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty());
        assertEquals(State.SCHEDULED, storedJob(id).state());
        assertNull(storedJob(id).claimedBy());
    }

    @Test
    void fetchDueAndClaimReturnsEmptyForZeroLimit() {
        final var id = newJob(Duration.ZERO);

        assertTrue(storage().fetchDueAndClaim(0).isEmpty());
        assertEquals(State.SCHEDULED, storedJob(id).state());
    }

    @Test
    void fetchDueAndClaimReturnsEmptyForNegativeLimit() {
        final var id = newJob(Duration.ZERO);

        assertTrue(storage().fetchDueAndClaim(-1).isEmpty());
        assertEquals(State.SCHEDULED, storedJob(id).state());
    }

    @Test
    void fetchDueAndClaimRespectsLimit() {
        newJob(Duration.ZERO);
        newJob(Duration.ZERO);
        newJob(Duration.ZERO);

        assertEquals(2, storage().fetchDueAndClaim(2).size());
        assertEquals(1, countIn(State.SCHEDULED));
        assertEquals(2, countIn(State.PROCESSING));
    }

    @Test
    void fetchDueAndClaimClaimsOldestScheduledFirst() {
        final var second = newJob(Duration.ZERO);
        final var third = newJob(Duration.ZERO);
        final var first = newJob(Duration.ZERO);

        final var past = Instant.now().minusSeconds(1);
        inspector().setScheduledAt(first, past.minusSeconds(30));
        inspector().setScheduledAt(second, past.minusSeconds(20));
        inspector().setScheduledAt(third, past.minusSeconds(10));

        assertEquals(List.of(first, second, third), claimedIds());
    }

    @Test
    void fetchDueAndClaimDoesNotClaimSameJobTwice() {
        final var id = newJob(Duration.ZERO);

        assertEquals(List.of(id), claimedIds());
        assertTrue(storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty());
    }

    // --------------------------------------------------------------- release

    @Test
    void releaseReturnsClaimedJobToQueue() {
        final var id = newJob(Duration.ZERO);
        final var scheduledAt = storedJob(id).scheduledAt();
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        storage().release(id);

        final var job = storedJob(id);
        assertEquals(State.SCHEDULED, job.state());
        assertEquals(0, job.attempts());
        assertNull(job.claimedBy());
        assertNull(job.claimedUntil());
        assertNull(job.lastError());
        assertEquals(scheduledAt, job.scheduledAt());
        assertEquals(List.of(id), claimedIds(), "a released job can be claimed again");
    }

    @Test
    void releaseThrowsForJobThatIsNotClaimed() {
        final var id = newJob(Duration.ZERO);

        assertThrows(StorageException.class, () -> storage().release(id));
        assertEquals(State.SCHEDULED, storedJob(id).state());
    }

    @Test
    void releaseThrowsForJobClaimedByAnotherNode() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertThrows(StorageException.class, () -> otherNode().release(id));

        assertEquals(State.PROCESSING, storedJob(id).state());
        assertEquals(NODE_ID, storedJob(id).claimedBy());
    }

    @Test
    void releaseThrowsForUnknownJob() {
        assertThrows(StorageException.class, () -> storage().release(UNKNOWN_ID));
    }

    // ---------------------------------------------------------- markSucceeded

    @Test
    void markSucceededCompletesClaimedJob() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        storage().markSucceeded(id);

        assertCompleted(id, State.SUCCEEDED, null);
    }

    @Test
    void markSucceededCompletesJobThatWasNeverClaimed() {
        final var id = newJob(Duration.ZERO);

        storage().markSucceeded(id);

        assertCompleted(id, State.SUCCEEDED, null);
    }

    @Test
    void markSucceededCompletesJobAfterClaimExpiry() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        inspector().expireClaim(id, Instant.now().minusSeconds(1));

        storage().markSucceeded(id);

        assertEquals(State.SUCCEEDED, storedJob(id).state());
    }

    @Test
    void markSucceededThrowsForCompletedJob() {
        final var id = newJob(Duration.ZERO);
        storage().markSucceeded(id);

        assertThrows(StorageException.class, () -> storage().markSucceeded(id));

        assertEquals(State.SUCCEEDED, storedJob(id).state());
        assertEquals(1, storedJob(id).attempts());
    }

    @Test
    void markSucceededThrowsForUnknownJob() {
        assertThrows(StorageException.class, () -> storage().markSucceeded(UNKNOWN_ID));
    }

    // ------------------------------------------------------------- markFailed

    @Test
    void markFailedFailsClaimedJob() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        storage().markFailed(id, "processing failed");

        assertCompleted(id, State.FAILED, "processing failed");
    }

    @Test
    void markFailedFailsJobThatWasNeverClaimed() {
        final var id = newJob(Duration.ZERO);

        storage().markFailed(id, "failure");

        assertCompleted(id, State.FAILED, "failure");
    }

    @Test
    void markFailedFailsJobAfterClaimExpiry() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        inspector().expireClaim(id, Instant.now().minusSeconds(1));

        storage().markFailed(id, "failure");

        assertEquals(State.FAILED, storedJob(id).state());
    }

    @Test
    void markFailedThrowsForCompletedJob() {
        final var id = newJob(Duration.ZERO);
        storage().markFailed(id, "failure");

        assertThrows(StorageException.class, () -> storage().markFailed(id, "again"));

        assertEquals(State.FAILED, storedJob(id).state());
        assertEquals(1, storedJob(id).attempts());
    }

    @Test
    void markFailedThrowsForUnknownJob() {
        assertThrows(StorageException.class, () -> storage().markFailed(UNKNOWN_ID, "failure"));
    }

    // -------------------------------------------------------- markRescheduled

    @Test
    void markRescheduledSchedulesRetry() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        final var before = Instant.now();

        storage().markRescheduled(id, "temporary error", Duration.ofMinutes(5));

        final var job = storedJob(id);
        assertEquals(State.SCHEDULED, job.state());
        assertEquals(1, job.attempts());
        assertEquals("temporary error", job.lastError());
        assertNull(job.claimedBy());
        assertNull(job.claimedUntil());
        assertNear(before.plus(Duration.ofMinutes(5)), job.scheduledAt());
        assertTrue(storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty(), "the retry is not due yet");
    }

    @Test
    void markRescheduledWithZeroDelayIsImmediatelyClaimable() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        storage().markRescheduled(id, "retry", Duration.ZERO);

        assertEquals(State.SCHEDULED, storedJob(id).state());
        assertNear(Instant.now(), storedJob(id).scheduledAt());
        assertEquals(List.of(id), claimedIds());
    }

    @Test
    void markRescheduledRejectsNegativeDelay() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertThrows(
                IllegalArgumentException.class,
                () -> storage().markRescheduled(id, "error", Duration.ofSeconds(-1)));

        assertEquals(State.PROCESSING, storedJob(id).state());
    }

    @Test
    void markRescheduledThrowsForJobThatIsNotClaimed() {
        final var id = newJob(Duration.ZERO);

        assertThrows(
                StorageException.class,
                () -> storage().markRescheduled(id, "error", Duration.ZERO));

        assertEquals(State.SCHEDULED, storedJob(id).state());
    }

    @Test
    void markRescheduledThrowsForJobClaimedByAnotherNode() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertThrows(
                StorageException.class,
                () -> otherNode().markRescheduled(id, "error", Duration.ZERO));

        assertEquals(State.PROCESSING, storedJob(id).state());
        assertEquals(NODE_ID, storedJob(id).claimedBy());
    }

    @Test
    void markRescheduledThrowsForUnknownJob() {
        assertThrows(
                StorageException.class,
                () -> storage().markRescheduled(UNKNOWN_ID, "error", Duration.ZERO));
    }

    // --------------------------------------------------- requeueOrphanedJobs

    @Test
    void requeueOrphanedJobsReturnsZeroWhenNothingIsClaimed() {
        final var id = newJob(Duration.ZERO);

        assertEquals(0, storage().requeueOrphanedJobs());
        assertEquals(State.SCHEDULED, storedJob(id).state());
    }

    @Test
    void requeueOrphanedJobsKeepsLiveClaims() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertEquals(0, storage().requeueOrphanedJobs());
        assertEquals(State.PROCESSING, storedJob(id).state());
    }

    @Test
    void requeueOrphanedJobsRequeuesExpiredClaimWithRetriesLeft() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        inspector().expireClaim(id, Instant.now().minusSeconds(1));
        final var before = Instant.now();

        assertEquals(1, storage().requeueOrphanedJobs());

        final var job = storedJob(id);
        assertEquals(State.SCHEDULED, job.state());
        assertEquals(1, job.attempts());
        assertNotNull(job.lastError());
        assertNull(job.claimedBy());
        assertNull(job.claimedUntil());
        assertNear(before, job.scheduledAt());
        assertEquals(List.of(id), claimedIds(), "a re-queued job is due immediately");
    }

    @Test
    void requeueOrphanedJobsFailsExpiredClaimWithoutRetriesLeft() {
        final var id = storage().newJob(Duration.ZERO, details(), new JobOptions(0, MAX_TIMEOUT));
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        inspector().expireClaim(id, Instant.now().minusSeconds(1));

        assertEquals(1, storage().requeueOrphanedJobs());

        final var job = storedJob(id);
        assertEquals(State.FAILED, job.state());
        assertEquals(1, job.attempts());
        assertNotNull(job.lastError());
        assertNull(job.scheduledAt());
        assertNull(job.claimedBy());
        assertNull(job.claimedUntil());
        assertTrue(storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty());
    }

    @Test
    void requeueOrphanedJobsCountsRequeuedAndFailedJobs() {
        final var requeued = newJob(Duration.ZERO);
        final var failed =
                storage().newJob(Duration.ZERO, details(), new JobOptions(0, MAX_TIMEOUT));
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        inspector().expireClaim(requeued, Instant.now().minusSeconds(1));
        inspector().expireClaim(failed, Instant.now().minusSeconds(1));

        assertEquals(2, storage().requeueOrphanedJobs());

        assertEquals(State.SCHEDULED, storedJob(requeued).state());
        assertEquals(State.FAILED, storedJob(failed).state());
    }

    @Test
    void requeueOrphanedJobsDoesNotTouchJobsTwice() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        inspector().expireClaim(id, Instant.now().minusSeconds(1));

        assertEquals(1, storage().requeueOrphanedJobs());
        assertEquals(0, storage().requeueOrphanedJobs());
    }

    // ---------------------------------------------------------------- helpers

    /** Provider under test, created for every test. */
    protected final StorageProvider storage() {
        return requireNonNull(storage);
    }

    /** Provider of {@link #OTHER_NODE_ID}, sharing the storage of the provider under test. */
    protected final StorageProvider otherNode() {
        return createProvider(OTHER_NODE_ID);
    }

    /** Details used by the jobs created in these tests. */
    protected final JobDetails details() {
        return new JobDetails("test-job", Map.of("key", "value"));
    }

    /** Options used by the jobs created in these tests. */
    protected final JobOptions options() {
        return new JobOptions(10, MAX_TIMEOUT);
    }

    /** Creates a job due after the given delay, stored by the provider under test. */
    protected final String newJob(final Duration delay) {
        return storage().newJob(delay, details(), options());
    }

    /** Snapshot of a stored job, failing when it is not stored. */
    protected final StoredJob storedJob(final String id) {
        final var job = inspector().find(id);
        assertNotNull(job, () -> "job " + id + " is not stored");
        return job;
    }

    /** Ids of the jobs claimed by the provider under test, in claim order. */
    protected final List<String> claimedIds() {
        return storage().fetchDueAndClaim(CLAIM_LIMIT).stream().map(Job::id).toList();
    }

    /** Number of stored jobs in the given state. */
    protected final long countIn(final State state) {
        return inspector().findAll().stream().filter(job -> job.state() == state).count();
    }

    private void assertCompleted(
            final String id, final State expectedState, final @Nullable String expectedError) {
        final var job = storedJob(id);
        assertEquals(expectedState, job.state());
        assertEquals(1, job.attempts());
        assertNull(job.scheduledAt());
        assertNull(job.claimedBy());
        assertNull(job.claimedUntil());
        assertEquals(expectedError, job.lastError());
        assertNotNull(storage().findById(id), "a completed job stays readable");
        assertTrue(
                storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty(),
                "a completed job is not claimed again");
    }

    /**
     * Asserts that {@code actual} was stamped between {@code before} and {@code after}, allowing
     * for the clock tolerance and for a stored timestamp of lower precision than {@link
     * Instant#now()}.
     */
    protected final void assertRecent(
            final Instant before, final Instant after, final Instant actual) {
        final var lowerBound = before.minus(clockTolerance());
        final var upperBound = after.plus(clockTolerance());
        assertFalse(actual.isBefore(lowerBound), () -> actual + " is before " + lowerBound);
        assertFalse(actual.isAfter(upperBound), () -> actual + " is after " + upperBound);
    }

    private void assertNear(final Instant expected, final @Nullable Instant actual) {
        assertNotNull(actual);
        final var delta = Duration.between(expected, actual).abs();
        assertTrue(
                delta.compareTo(clockTolerance()) <= 0,
                () -> "expected " + expected + " but was " + actual + " (" + delta + " apart)");
    }
}
