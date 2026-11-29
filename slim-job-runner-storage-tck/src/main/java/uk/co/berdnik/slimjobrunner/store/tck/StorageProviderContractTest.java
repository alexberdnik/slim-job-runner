package uk.co.berdnik.slimjobrunner.store.tck;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.spi.StorageException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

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
 *   <li>{@code newJob} round-trips {@code params} for the JSON-compatible values {@code null},
 *       {@code String}, {@code Boolean}, {@code Integer}, {@code Long}, {@code Double}, {@code
 *       Map<String, ...>} and {@code List<...>}, nested arbitrarily. Numbers keep their value, not
 *       their boxed type: a whole number may come back as {@code Integer} or {@code Long}.
 *   <li>{@code fetchDueAndClaim} claims at most {@code limit} due jobs, oldest {@code scheduledAt}
 *       first, marking them {@code PROCESSING} for this node for the job's {@code maxTimeout}; a
 *       claimed job is never handed out twice.
 *   <li>{@code release} puts a job claimed by this node back to {@code SCHEDULED} without counting
 *       an attempt.
 *   <li>{@code markSucceeded} / {@code markFailed} finish a job from {@code SCHEDULED} or {@code
 *       PROCESSING} (regardless of the claim owner and of an expired claim), count the attempt and
 *       never make it claimable again.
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

    public StorageProviderContractTest() {}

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
        final var id = storage().newJob(Duration.ofMinutes(5), details(), options());

        assertNotNull(id);
        assertFalse(id.isBlank());

        assertThrows(StorageException.class, () -> storage().release(id), "a new job has no claim");
        assertTrue(storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty(), "the job is not due yet");
    }

    @Test
    void newJobWithoutDelayIsDueImmediately() {
        final var id = newJob(Duration.ZERO);

        assertEquals(List.of(id), claimedIds());
    }

    @Test
    void newJobGeneratesUniqueIds() {
        final var first = newJob(Duration.ZERO);
        final var second = newJob(Duration.ZERO);

        assertNotEquals(first, second);
        assertEquals(Set.of(first, second), Set.copyOf(claimedIds()));
    }

    @Test
    void newJobRoundTripsTypeVerbatim() {
        final var id =
                storage().newJob(Duration.ZERO, new JobDetails("$$NOW", Map.of()), options());
        final var claimed = storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertEquals(List.of(id), ids(claimed));
        assertEquals("$$NOW", claimed.getFirst().details().type());
    }

    @Test
    void newJobRoundTripsMaxTimeoutBeyondIntegerMillis() {
        final var maxTimeout = Duration.ofDays(30);
        final var id = storage().newJob(Duration.ZERO, details(), new JobOptions(10, maxTimeout));
        final var claimed = storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertEquals(List.of(id), ids(claimed));
        assertEquals(maxTimeout, claimed.getFirst().options().maxTimeout());
    }

    // ------------------------------------------------------------------ params

    @Test
    void paramsRoundTripScalarValues() {
        final var params = new LinkedHashMap<String, Object>();
        params.put("null", null);
        params.put("string", "value");
        params.put("empty-string", "");
        params.put("boolean-true", true);
        params.put("boolean-false", false);

        assertEquals(params, roundTripParams(params));
    }

    @Test
    void paramsRoundTripNumberValues() {
        final var params = new LinkedHashMap<String, Object>();
        params.put("int", 42);
        params.put("int-min", Integer.MIN_VALUE);
        params.put("int-max", Integer.MAX_VALUE);
        params.put("long", 42L);
        params.put("long-min", Long.MIN_VALUE);
        params.put("long-max", Long.MAX_VALUE);
        params.put("double", 4.2);
        params.put("double-max", Double.MAX_VALUE);
        params.put("double-min", Double.MIN_VALUE);
        params.put("negative-zero", -0.0);

        assertSameValue(params, roundTripParams(params));
    }

    @Test
    void paramsRoundTripNestedContainers() {
        final var address = new LinkedHashMap<String, Object>();
        address.put("city", "London");
        address.put("zip", null);

        final var item = new LinkedHashMap<String, Object>();
        item.put("sku", "A-1");
        item.put("tags", List.of("new", 1, true));

        final var params = new LinkedHashMap<String, Object>();
        params.put("address", address);
        params.put("items", List.of(item, Map.of("sku", "B-2")));
        params.put("matrix", List.of(List.of(1, 2), List.of(3)));
        params.put(
                "deep",
                Map.of(
                        "level-1",
                        Map.of("level-2", Map.of("level-3", List.of(Map.of("level-5", 5))))));
        params.put("empty-map", Map.of());
        params.put("empty-list", List.of());
        params.put("nulls", Arrays.asList(null, null));

        assertEquals(params, roundTripParams(params));
    }

    @Test
    void paramsRoundTripStringValuesAndKeys() {
        final var params = new LinkedHashMap<String, Object>();
        params.put("unicode", "привет 🚀 日本語");
        params.put("escaped", "quotes \" ' backslash \\ newline \n tab \t");
        params.put("ключ с пробелом", "unicode key");
        params.put("dotted.key", "dots in a key");
        params.put("$dollar", "dollar in a key");
        params.put("operator-like", List.of("$literal", "$$NOW", "$sum", "$where"));

        assertEquals(params, roundTripParams(params));
    }

    // ------------------------------------------------------- fetchDueAndClaim

    @Test
    void fetchDueAndClaimClaimsDueJob() {
        final var id = newJob(Duration.ZERO);

        final var claimed = storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertEquals(List.of(id), ids(claimed));
        assertEquals(0, claimed.getFirst().attempts());

        assertDoesNotThrow(() -> storage().release(id), "the claim belongs to this node");
    }

    @Test
    void fetchDueAndClaimUsesJobMaxTimeout() {
        final var timeout = Duration.ofMinutes(5);
        final var id = storage().newJob(Duration.ZERO, details(), new JobOptions(10, timeout));
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        final var almostExpired = timeout.minusSeconds(10);
        final var expired = timeout.plusSeconds(10);

        inspector().ageClaim(id, almostExpired);
        assertEquals(0, storage().requeueOrphanedJobs(), "alive at 80% of the timeout");
        assertTrue(storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty(), "the claim is still held");

        inspector().ageClaim(id, expired);
        assertEquals(1, storage().requeueOrphanedJobs(), "expired at 110% of the timeout");

        final var reclaimed = storage().fetchDueAndClaim(CLAIM_LIMIT);
        assertEquals(List.of(id), ids(reclaimed), "the re-queued job is due immediately");
        assertEquals(1, reclaimed.getFirst().attempts());
    }

    @Test
    void fetchDueAndClaimSkipsJobsThatAreNotDue() {
        final var id = newJob(Duration.ofMinutes(10));

        assertTrue(storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty());

        inspector().setScheduledAt(id, Instant.now());
        assertEquals(List.of(id), claimedIds(), "the job is claimable once it is due");
    }

    @Test
    void fetchDueAndClaimReturnsEmptyForZeroLimit() {
        final var id = newJob(Duration.ZERO);

        assertTrue(storage().fetchDueAndClaim(0).isEmpty());
        assertEquals(List.of(id), claimedIds(), "a job skipped by the limit stays claimable");
    }

    @Test
    void fetchDueAndClaimReturnsEmptyForNegativeLimit() {
        final var id = newJob(Duration.ZERO);

        assertTrue(storage().fetchDueAndClaim(-1).isEmpty());
        assertEquals(List.of(id), claimedIds(), "a job skipped by the limit stays claimable");
    }

    @Test
    void fetchDueAndClaimRespectsLimit() {
        final var first = newJob(Duration.ZERO);
        final var second = newJob(Duration.ZERO);
        final var third = newJob(Duration.ZERO);
        final var expected = Set.of(first, second, third);

        final var limited = storage().fetchDueAndClaim(2);
        final var rest = storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertEquals(2, limited.size());
        assertEquals(1, rest.size());

        final var claimed = new ArrayList<>(ids(limited));
        claimed.addAll(ids(rest));
        assertEquals(expected, Set.copyOf(claimed), "every job is claimed exactly once");
    }

    @Test
    void fetchDueAndClaimClaimsOldestScheduledFirst() {
        final var first = newJob(Duration.ZERO);
        final var second = newJob(Duration.ZERO);
        final var third = newJob(Duration.ZERO);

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
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        storage().release(id);

        final var reclaimed = storage().fetchDueAndClaim(CLAIM_LIMIT);
        assertEquals(List.of(id), ids(reclaimed), "a released job can be claimed again");
        assertEquals(0, reclaimed.getFirst().attempts(), "release does not count an attempt");
    }

    @Test
    void releaseThrowsForJobThatIsNotClaimed() {
        final var id = newJob(Duration.ZERO);

        assertThrows(StorageException.class, () -> storage().release(id));

        assertEquals(List.of(id), claimedIds(), "the job is still scheduled");
    }

    @Test
    void releaseThrowsForJobClaimedByAnotherNode() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertThrows(StorageException.class, () -> otherNode().release(id));

        // the second provider must not have taken over the claim
        storage().release(id);
        assertEquals(List.of(id), claimedIds());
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

        assertTerminal(id);
    }

    @Test
    void markSucceededCompletesJobThatWasNeverClaimed() {
        final var id = newJob(Duration.ZERO);

        storage().markSucceeded(id);

        assertTerminal(id);
    }

    @Test
    void markSucceededCompletesJobAfterClaimExpiry() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        expireClaim(id);

        storage().markSucceeded(id);

        assertTerminal(id);
    }

    @Test
    void markSucceededThrowsForCompletedJob() {
        final var id = newJob(Duration.ZERO);
        storage().markSucceeded(id);

        assertThrows(StorageException.class, () -> storage().markSucceeded(id));

        assertTerminal(id);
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

        assertTerminal(id);
    }

    @Test
    void markFailedFailsJobThatWasNeverClaimed() {
        final var id = newJob(Duration.ZERO);

        storage().markFailed(id, "failure");

        assertTerminal(id);
    }

    @Test
    void markFailedFailsJobAfterClaimExpiry() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        expireClaim(id);

        storage().markFailed(id, "failure");

        assertTerminal(id);
    }

    @Test
    void markFailedThrowsForCompletedJob() {
        final var id = newJob(Duration.ZERO);
        storage().markFailed(id, "failure");

        assertThrows(StorageException.class, () -> storage().markFailed(id, "again"));

        assertTerminal(id);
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

        storage().markRescheduled(id, "temporary error", Duration.ofMinutes(5));

        assertThrows(StorageException.class, () -> storage().release(id), "the claim is cleared");
        assertTrue(storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty(), "the retry is not due yet");
    }

    @Test
    void markRescheduledWithZeroDelayIsImmediatelyClaimable() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        storage().markRescheduled(id, "retry", Duration.ZERO);

        final var reclaimed = storage().fetchDueAndClaim(CLAIM_LIMIT);
        assertEquals(List.of(id), ids(reclaimed));
        assertEquals(1, reclaimed.getFirst().attempts(), "the failed attempt is counted");
    }

    @Test
    void markRescheduledRejectsNegativeDelay() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertThrows(
                IllegalArgumentException.class,
                () -> storage().markRescheduled(id, "error", Duration.ofSeconds(-1)));

        assertTrue(storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty(), "the claim is untouched");
    }

    @Test
    void markRescheduledThrowsForJobThatIsNotClaimed() {
        final var id = newJob(Duration.ZERO);

        assertThrows(
                StorageException.class,
                () -> storage().markRescheduled(id, "error", Duration.ZERO));

        assertEquals(List.of(id), claimedIds(), "the job is still scheduled");
    }

    @Test
    void markRescheduledThrowsForJobClaimedByAnotherNode() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertThrows(
                StorageException.class,
                () -> otherNode().markRescheduled(id, "error", Duration.ZERO));

        // the second provider must not have taken over the claim
        storage().release(id);
        assertEquals(List.of(id), claimedIds());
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
        assertEquals(List.of(id), claimedIds(), "the scheduled job is untouched");
    }

    @Test
    void requeueOrphanedJobsKeepsLiveClaims() {
        newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);

        assertEquals(0, storage().requeueOrphanedJobs());
        assertTrue(storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty(), "the claim is still alive");
    }

    @Test
    void requeueOrphanedJobsRequeuesExpiredClaimWithRetriesLeft() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        expireClaim(id);

        assertEquals(1, storage().requeueOrphanedJobs());

        assertThrows(StorageException.class, () -> storage().release(id), "the claim is cleared");

        final var reclaimed = storage().fetchDueAndClaim(CLAIM_LIMIT);
        assertEquals(List.of(id), ids(reclaimed), "a re-queued job is due immediately");
        assertEquals(1, reclaimed.getFirst().attempts(), "the re-queue counts the attempt");
    }

    @Test
    void requeueOrphanedJobsFailsExpiredClaimWithoutRetriesLeft() {
        final var id = storage().newJob(Duration.ZERO, details(), new JobOptions(0, MAX_TIMEOUT));
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        expireClaim(id);

        assertEquals(1, storage().requeueOrphanedJobs());

        assertTerminal(id);
    }

    @Test
    void requeueOrphanedJobsCountsRequeuedAndFailedJobs() {
        final var requeued = newJob(Duration.ZERO);
        final var failed =
                storage().newJob(Duration.ZERO, details(), new JobOptions(0, MAX_TIMEOUT));
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        expireClaim(requeued);
        expireClaim(failed);

        assertEquals(2, storage().requeueOrphanedJobs());

        assertEquals(List.of(requeued), claimedIds(), "the re-queued job is due now");
        assertTerminal(failed);
    }

    @Test
    void requeueOrphanedJobsDoesNotTouchJobsTwice() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(CLAIM_LIMIT);
        expireClaim(id);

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

    /** Stores {@code params} and returns them as read back from the claimed job. */
    protected final Map<String, Object> roundTripParams(final Map<String, Object> params) {
        final var id =
                storage().newJob(Duration.ZERO, new JobDetails("params-job", params), options());
        final var claimed = storage().fetchDueAndClaim(CLAIM_LIMIT);
        assertEquals(List.of(id), ids(claimed), "the job with the params is claimable");
        return claimed.getFirst().details().params();
    }

    /** Pretends the claim of the job expired, as if the node holding it had died. */
    protected final void expireClaim(final String id) {
        inspector().ageClaim(id, MAX_TIMEOUT.multipliedBy(2));
    }

    /** Ids of the jobs claimed by the provider under test, in claim order. */
    protected final List<String> claimedIds() {
        return ids(storage().fetchDueAndClaim(CLAIM_LIMIT));
    }

    private static List<String> ids(final List<Job> jobs) {
        return jobs.stream().map(Job::id).toList();
    }

    /** Asserts the job is finished: it is never handed out again and cannot be acted on. */
    protected final void assertTerminal(final String id) {
        assertThrows(
                StorageException.class, () -> storage().release(id), "a finished job has no claim");
        assertThrows(
                StorageException.class,
                () -> storage().markRescheduled(id, "probe", Duration.ZERO),
                "a finished job cannot be re-scheduled");
        assertThrows(
                StorageException.class,
                () -> storage().markSucceeded(id),
                "a finished job cannot be completed again");
        assertTrue(
                storage().fetchDueAndClaim(CLAIM_LIMIT).isEmpty(),
                "a finished job is not claimed again");
        assertEquals(0, storage().requeueOrphanedJobs(), "a finished job is not re-queued");
    }

    /**
     * Asserts that {@code actual} holds the same value as {@code expected}: containers and scalars
     * exactly, numbers by value because storage may narrow their boxed type.
     */
    private static void assertSameValue(
            final @Nullable Object expected, final @Nullable Object actual) {
        switch (expected) {
            case null -> assertNull(actual);
            case Map<?, ?> map -> {
                if (!(actual instanceof Map<?, ?> actualMap)) {
                    throw new AssertionError("expected a map but was: " + actual);
                }
                assertEquals(map.keySet(), actualMap.keySet());
                map.forEach((key, value) -> assertSameValue(value, actualMap.get(key)));
            }
            case List<?> list -> {
                if (!(actual instanceof List<?> actualList)) {
                    throw new AssertionError("expected a list but was: " + actual);
                }
                assertEquals(list.size(), actualList.size());
                for (var i = 0; i < list.size(); i++) {
                    assertSameValue(list.get(i), actualList.get(i));
                }
            }
            case Double number -> {
                if (!(actual instanceof Number actualNumber)) {
                    throw new AssertionError("expected a number but was: " + actual);
                }
                assertEquals(number.doubleValue(), actualNumber.doubleValue());
            }
            case Number number -> {
                if (!(actual instanceof Number actualNumber) || actualNumber instanceof Double) {
                    throw new AssertionError("expected a whole number but was: " + actual);
                }
                assertEquals(number.longValue(), actualNumber.longValue());
            }
            default -> assertEquals(expected, actual);
        }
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
}
