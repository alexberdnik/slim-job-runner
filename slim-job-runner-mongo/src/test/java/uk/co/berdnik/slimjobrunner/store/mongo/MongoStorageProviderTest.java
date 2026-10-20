package uk.co.berdnik.slimjobrunner.store.mongo;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import de.flapdoodle.commons.reverse.TransitionWalker;
import de.flapdoodle.embed.mongo.distribution.Version;
import de.flapdoodle.embed.mongo.transitions.Mongod;
import de.flapdoodle.embed.mongo.transitions.RunningMongodProcess;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;

/**
 * Tests {@link MongoStorageProvider} against a real {@code mongod} started by flapdoodle.
 *
 * <p>Timestamps are written by the server ({@code $$NOW}), so assertions on them compare against
 * the client clock with {@link #TOLERANCE}.
 */
final class MongoStorageProviderTest {

    private static final String NODE_ID = "test-node";
    private static final Duration TOLERANCE = Duration.ofSeconds(2);
    private static final Duration JOB_TIMEOUT = Duration.ofMinutes(1);

    /** Persisted field names, see {@link Queries}. */
    private static final String ID = "_id";

    private static final String VERSION = "version";
    private static final String STATE = "state";
    private static final String TYPE = "type";
    private static final String PARAMS = "params";
    private static final String MAX_RETRIES = "max_retries";
    private static final String MAX_TIMEOUT_MS = "max_timeout_ms";
    private static final String CREATED_AT = "created_at";
    private static final String SCHEDULED_AT = "scheduled_at";
    private static final String UPDATED_AT = "updated_at";
    private static final String CLAIMED_UNTIL = "claimed_until";
    private static final String CLAIMED_BY = "claimed_by";
    private static final String ATTEMPTS = "attempts";
    private static final String LAST_ERROR = "last_error";

    private static final String SCHEDULED = "SCHEDULED";
    private static final String PROCESSING = "PROCESSING";
    private static final String SUCCEEDED = "SUCCEEDED";
    private static final String FAILED = "FAILED";

    private static TransitionWalker.ReachedState<RunningMongodProcess> mongod;
    private static MongoClient client;
    private static MongoDatabase database;

    private MongoCollection<Document> jobs;
    private MongoStorageProvider storage;

    private final JobDetails details = new JobDetails("test-job", Map.of("key", "value"));
    private final JobOptions options = new JobOptions(10, JOB_TIMEOUT);

    @BeforeAll
    static void startMongod() {
        pinArchLinuxPlatform();
        mongod = Mongod.instance().start(Version.Main.V8_3);
        client = MongoClients.create("mongodb://" + mongod.current().getServerAddress());
        database = client.getDatabase("slim-job-runner-test");
    }

    @AfterAll
    static void stopMongod() {
        if (client != null) {
            client.close();
        }
        if (mongod != null) {
            mongod.close();
        }
    }

    /**
     * flapdoodle resolves a rolling distribution to an Ubuntu 20.04 build that needs {@code
     * libcrypto.so.1.1}; pinning the platform makes it resolve a build that runs on Arch Linux.
     */
    private static void pinArchLinuxPlatform() {
        if (System.getProperty("de.flapdoodle.os.override") != null || !isArchLinux()) {
            return;
        }
        System.setProperty("de.flapdoodle.os.override", "Linux|X86_64|Arch|ROLLING");
    }

    private static boolean isArchLinux() {
        try {
            return Files.readString(Path.of("/etc/os-release")).contains("ID=arch");
        } catch (final IOException e) {
            return false;
        }
    }

    @BeforeEach
    void setUp() {
        database.drop();
        jobs = database.getCollection("jobs");
        storage = new MongoStorageProvider(NODE_ID, jobs);
    }

    // ---------------------------------------------------------------- newJob

    @Test
    void newJobStoresScheduledJob() {
        final var before = Instant.now();
        final var id = newJob(Duration.ofMinutes(5));
        final var after = Instant.now();

        assertTrue(ObjectId.isValid(id));

        final var stored = doc(id);
        assertEquals(SCHEDULED, stored.getString(STATE));
        assertEquals("test-job", stored.getString(TYPE));
        assertEquals(Map.of("key", "value"), stored.get(PARAMS));
        assertEquals(10, stored.getInteger(MAX_RETRIES));
        assertEquals(JOB_TIMEOUT.toMillis(), stored.getLong(MAX_TIMEOUT_MS));
        assertEquals(0, stored.getInteger(ATTEMPTS));
        assertEquals(1, stored.getInteger(VERSION));
        assertFalse(stored.containsKey(CLAIMED_BY));
        assertFalse(stored.containsKey(CLAIMED_UNTIL));
        assertFalse(stored.containsKey(LAST_ERROR));

        assertRecent(before, after, time(id, CREATED_AT));
        assertRecent(before, after, time(id, UPDATED_AT));
        assertNear(before.plus(Duration.ofMinutes(5)), time(id, SCHEDULED_AT));
    }

    @Test
    void newJobGeneratesUniqueIds() {
        final var first = newJob(Duration.ZERO);
        final var second = newJob(Duration.ZERO);

        assertNotEquals(first, second);
        assertNotNull(doc(first));
        assertNotNull(doc(second));
    }

    // -------------------------------------------------------------- findById

    @Test
    void findByIdReturnsStoredJob() {
        final var id = newJob(Duration.ZERO);

        final var job = storage.findById(id);

        assertNotNull(job);
        assertEquals(id, job.id());
        assertEquals("test-job", job.details().type());
        assertEquals(Map.of("key", "value"), job.details().params());
        assertEquals(10, job.options().maxRetries());
        assertEquals(JOB_TIMEOUT, job.options().maxTimeout());
        assertEquals(0, job.attempts());
    }

    @Test
    void findByIdReturnsNullForUnknownId() {
        assertNull(storage.findById(ObjectId.get().toHexString()));
    }

    @Test
    void findByIdReturnsNullForMalformedId() {
        assertNull(storage.findById("unknown"));
    }

    // ------------------------------------------------------ fetchDueAndClaim

    @Test
    void fetchDueAndClaimClaimsDueJob() {
        final var dueId = newJob(Duration.ZERO);
        final var futureId = newJob(Duration.ofMinutes(10));

        final var claimed = storage.fetchDueAndClaim(10);

        assertEquals(List.of(dueId), claimed.stream().map(Job::id).toList());

        final var stored = doc(dueId);
        assertEquals(PROCESSING, stored.getString(STATE));
        assertEquals(NODE_ID, stored.getString(CLAIMED_BY));
        assertEquals(2, stored.getInteger(VERSION));
        assertEquals(0, stored.getInteger(ATTEMPTS));
        assertFalse(stored.containsKey(LAST_ERROR));
        assertNotNull(stored.getDate(SCHEDULED_AT), "scheduled_at is kept while processing");
        assertNear(Instant.now().plus(JOB_TIMEOUT), time(dueId, CLAIMED_UNTIL));

        assertEquals(SCHEDULED, state(futureId));
        assertFalse(doc(futureId).containsKey(CLAIMED_BY));
    }

    @Test
    void fetchDueAndClaimIncludesJobsScheduledExactlyNow() {
        final var id = newJob(Duration.ZERO);

        assertEquals(List.of(id), storage.fetchDueAndClaim(10).stream().map(Job::id).toList());
    }

    @Test
    void fetchDueAndClaimReturnsEmptyWhenLimitIsZero() {
        newJob(Duration.ZERO);

        assertTrue(storage.fetchDueAndClaim(0).isEmpty());
    }

    @Test
    void fetchDueAndClaimReturnsEmptyWhenLimitIsNegative() {
        final var id = newJob(Duration.ZERO);

        assertTrue(storage.fetchDueAndClaim(-1).isEmpty());
        assertEquals(SCHEDULED, state(id));
    }

    @Test
    void fetchDueAndClaimRespectsLimit() {
        newJob(Duration.ZERO);
        newJob(Duration.ZERO);
        newJob(Duration.ZERO);

        final var claimed = storage.fetchDueAndClaim(2);

        assertEquals(2, claimed.size());
        assertEquals(2, claimed.stream().map(Job::id).distinct().count());
        assertEquals(1L, jobs.countDocuments(Filters.eq(STATE, SCHEDULED)));
    }

    @Test
    void fetchDueAndClaimOrdersJobsByScheduledTime() {
        final var second = newJob(Duration.ZERO);
        final var third = newJob(Duration.ZERO);
        final var first = newJob(Duration.ZERO);

        final var now = Instant.now();
        setTime(first, SCHEDULED_AT, now.minusSeconds(30));
        setTime(second, SCHEDULED_AT, now.minusSeconds(20));
        setTime(third, SCHEDULED_AT, now.minusSeconds(10));

        final var claimed = storage.fetchDueAndClaim(3);

        assertEquals(List.of(first, second, third), claimed.stream().map(Job::id).toList());
    }

    @Test
    void fetchDueAndClaimDoesNotClaimSameJobTwice() {
        final var id = newJob(Duration.ZERO);

        final var first = storage.fetchDueAndClaim(10);
        final var second = storage.fetchDueAndClaim(10);

        assertEquals(List.of(id), first.stream().map(Job::id).toList());
        assertTrue(second.isEmpty());
    }

    // --------------------------------------------------------------- release

    @Test
    void releaseReturnsClaimedJobToScheduledState() {
        final var id = newJob(Duration.ZERO);
        final var scheduledAt = time(id, SCHEDULED_AT);
        storage.fetchDueAndClaim(1);

        storage.release(id);

        final var stored = doc(id);
        assertEquals(SCHEDULED, stored.getString(STATE));
        assertEquals(scheduledAt, time(id, SCHEDULED_AT), "scheduled_at is untouched");
        assertEquals(0, stored.getInteger(ATTEMPTS));
        assertEquals(3, stored.getInteger(VERSION));
        assertFalse(stored.containsKey(CLAIMED_BY));
        assertFalse(stored.containsKey(CLAIMED_UNTIL));
        assertFalse(stored.containsKey(LAST_ERROR));
    }

    @Test
    void releaseThrowsForScheduledJob() {
        final var id = newJob(Duration.ZERO);

        assertThrows(InvalidJobStateException.class, () -> storage.release(id));
        assertEquals(SCHEDULED, state(id));
    }

    @Test
    void releaseThrowsForJobClaimedByAnotherNode() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1);

        final var otherNode = new MongoStorageProvider("other-node", jobs);

        assertThrows(InvalidJobStateException.class, () -> otherNode.release(id));
        assertEquals(PROCESSING, state(id));
        assertEquals(NODE_ID, doc(id).getString(CLAIMED_BY));
    }

    @Test
    void releaseThrowsForUnknownJob() {
        assertThrows(
                InvalidJobStateException.class,
                () -> storage.release(ObjectId.get().toHexString()));
    }

    // ---------------------------------------------------------- markSucceeded

    @Test
    void markSucceededCompletesClaimedJob() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1);

        storage.markSucceeded(id);

        final var stored = doc(id);
        assertEquals(SUCCEEDED, stored.getString(STATE));
        assertEquals(1, stored.getInteger(ATTEMPTS));
        assertEquals(3, stored.getInteger(VERSION));
        assertFalse(stored.containsKey(SCHEDULED_AT));
        assertFalse(stored.containsKey(CLAIMED_BY));
        assertFalse(stored.containsKey(CLAIMED_UNTIL));
        assertFalse(stored.containsKey(LAST_ERROR));
    }

    @Test
    void markSucceededCompletesScheduledJob() {
        final var id = newJob(Duration.ZERO);

        storage.markSucceeded(id);

        assertEquals(SUCCEEDED, state(id));
        assertEquals(1, attempts(id));
    }

    @Test
    void markSucceededIgnoresExpiredClaim() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1);
        expireClaim(id);

        storage.markSucceeded(id);

        assertEquals(SUCCEEDED, state(id));
    }

    @Test
    void markSucceededThrowsForCompletedJob() {
        final var id = newJob(Duration.ZERO);
        storage.markSucceeded(id);

        assertThrows(InvalidJobStateException.class, () -> storage.markSucceeded(id));
        assertEquals(SUCCEEDED, state(id));
        assertEquals(1, attempts(id));
    }

    // ------------------------------------------------------------- markFailed

    @Test
    void markFailedMarksClaimedJobFailed() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1);

        storage.markFailed(id, "processing failed");

        final var stored = doc(id);
        assertEquals(FAILED, stored.getString(STATE));
        assertEquals("processing failed", stored.getString(LAST_ERROR));
        assertEquals(1, stored.getInteger(ATTEMPTS));
        assertEquals(3, stored.getInteger(VERSION));
        assertFalse(stored.containsKey(SCHEDULED_AT));
        assertFalse(stored.containsKey(CLAIMED_BY));
        assertFalse(stored.containsKey(CLAIMED_UNTIL));
    }

    @Test
    void markFailedCompletesScheduledJob() {
        final var id = newJob(Duration.ZERO);

        storage.markFailed(id, "failure");

        assertEquals(FAILED, state(id));
        assertEquals(1, attempts(id));
    }

    @Test
    void markFailedIgnoresExpiredClaim() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1);
        expireClaim(id);

        storage.markFailed(id, "failure");

        assertEquals(FAILED, state(id));
    }

    @Test
    void markFailedThrowsForUnknownJob() {
        assertThrows(
                InvalidJobStateException.class,
                () -> storage.markFailed(ObjectId.get().toHexString(), "failure"));
    }

    // -------------------------------------------------------- markRescheduled

    @Test
    void markRescheduledSchedulesRetryAndIncrementsAttempts() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1);

        storage.markRescheduled(id, "temporary error", Duration.ofMinutes(5));

        final var stored = doc(id);
        assertEquals(SCHEDULED, stored.getString(STATE));
        assertEquals("temporary error", stored.getString(LAST_ERROR));
        assertEquals(1, stored.getInteger(ATTEMPTS));
        assertEquals(3, stored.getInteger(VERSION));
        assertFalse(stored.containsKey(CLAIMED_BY));
        assertFalse(stored.containsKey(CLAIMED_UNTIL));
        assertNear(Instant.now().plus(Duration.ofMinutes(5)), time(id, SCHEDULED_AT));
    }

    @Test
    void markRescheduledWithZeroDelayIsImmediatelyDue() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1);

        storage.markRescheduled(id, "retry", Duration.ZERO);

        assertEquals(SCHEDULED, state(id));
        assertNear(Instant.now(), time(id, SCHEDULED_AT));
        assertEquals(List.of(id), storage.fetchDueAndClaim(1).stream().map(Job::id).toList());
    }

    @Test
    void markRescheduledThrowsForJobClaimedByAnotherNode() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1);

        final var otherNode = new MongoStorageProvider("other-node", jobs);

        assertThrows(
                InvalidJobStateException.class,
                () -> otherNode.markRescheduled(id, "error", Duration.ZERO));
        assertEquals(PROCESSING, state(id));
    }

    @Test
    void markRescheduledThrowsForUnknownJob() {
        assertThrows(
                InvalidJobStateException.class,
                () ->
                        storage.markRescheduled(
                                ObjectId.get().toHexString(), "error", Duration.ZERO));
    }

    // --------------------------------------------------- requeueOrphanedJobs

    @Test
    void requeueOrphanedJobsReturnsZeroWhenNoJobsAreClaimed() {
        final var id = newJob(Duration.ZERO);

        assertEquals(0, storage.requeueOrphanedJobs());
        assertEquals(SCHEDULED, state(id));
    }

    @Test
    void requeueOrphanedJobsRequeuesExpiredClaim() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1);
        expireClaim(id);

        assertEquals(1, storage.requeueOrphanedJobs());

        final var stored = doc(id);
        assertEquals(SCHEDULED, stored.getString(STATE));
        assertEquals(1, stored.getInteger(ATTEMPTS));
        assertEquals("job re-queued after processing timeout", stored.getString(LAST_ERROR));
        assertFalse(stored.containsKey(CLAIMED_BY));
        assertFalse(stored.containsKey(CLAIMED_UNTIL));
        assertNear(Instant.now(), time(id, SCHEDULED_AT));
    }

    @Test
    void requeueOrphanedJobsFailsExpiredClaimWithoutRetriesLeft() {
        final var id = storage.newJob(Duration.ZERO, details, new JobOptions(0, JOB_TIMEOUT));
        storage.fetchDueAndClaim(1);
        expireClaim(id);

        assertEquals(1, storage.requeueOrphanedJobs());

        final var stored = doc(id);
        assertEquals(FAILED, stored.getString(STATE));
        assertEquals(1, stored.getInteger(ATTEMPTS));
        assertEquals("job failed after exhausting retries", stored.getString(LAST_ERROR));
        assertFalse(stored.containsKey(SCHEDULED_AT));
        assertFalse(stored.containsKey(CLAIMED_BY));
        assertFalse(stored.containsKey(CLAIMED_UNTIL));
    }

    @Test
    void requeueOrphanedJobsIgnoresLiveClaims() {
        final var id = newJob(Duration.ZERO);
        storage.fetchDueAndClaim(1);

        assertEquals(0, storage.requeueOrphanedJobs());
        assertEquals(PROCESSING, state(id));
    }

    @Test
    void requeueOrphanedJobsRequeuesAndFailsOrphansTogether() {
        final var requeued = newJob(Duration.ZERO);
        final var failed = storage.newJob(Duration.ZERO, details, new JobOptions(0, JOB_TIMEOUT));
        storage.fetchDueAndClaim(2);
        expireClaim(requeued);
        expireClaim(failed);

        assertEquals(2, storage.requeueOrphanedJobs());

        assertEquals(SCHEDULED, state(requeued));
        assertEquals(FAILED, state(failed));
    }

    // ---------------------------------------------------------------- helpers

    private String newJob(final Duration delay) {
        return storage.newJob(delay, details, options);
    }

    private Document doc(final String id) {
        final var stored = jobs.find(Filters.eq(ID, new ObjectId(id))).first();
        assertNotNull(stored, () -> "no job stored for " + id);
        return requireNonNull(stored);
    }

    private String state(final String id) {
        return doc(id).getString(STATE);
    }

    private int attempts(final String id) {
        return doc(id).getInteger(ATTEMPTS);
    }

    private Instant time(final String id, final String field) {
        final var stored = doc(id);
        assertTrue(stored.containsKey(field), () -> id + " has no field " + field);
        return requireNonNull(stored.getDate(field)).toInstant();
    }

    private void setTime(final String id, final String field, final Instant value) {
        jobs.updateOne(
                Filters.eq(ID, new ObjectId(id)),
                new Document("$set", new Document(field, Date.from(value))));
    }

    /** Moves the claim deadline into the past, as if the owning node had died. */
    private void expireClaim(final String id) {
        setTime(id, CLAIMED_UNTIL, Instant.now().minusSeconds(1));
    }

    private static void assertRecent(
            final Instant before, final Instant after, final Instant actual) {
        assertNotNull(actual);
        assertFalse(actual.isBefore(before), () -> actual + " is before " + before);
        assertFalse(actual.isAfter(after), () -> actual + " is after " + after);
    }

    private static void assertNear(final Instant expected, final Instant actual) {
        assertNotNull(actual);
        final var delta = Duration.between(expected, actual).abs();
        assertTrue(
                delta.compareTo(TOLERANCE) <= 0,
                () -> "expected " + expected + " but was " + actual + " (" + delta + " apart)");
    }
}
