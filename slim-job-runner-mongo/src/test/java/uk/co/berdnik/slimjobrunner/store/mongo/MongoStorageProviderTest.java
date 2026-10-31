package uk.co.berdnik.slimjobrunner.store.mongo;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.spi.StorageException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.tck.StorageInspector;
import uk.co.berdnik.slimjobrunner.store.tck.StorageProviderContractTest;

/**
 * Runs the storage contract against {@link MongoStorageProvider} and a real {@code mongod} started
 * by flapdoodle, plus a few checks of the persisted document itself.
 */
final class MongoStorageProviderTest extends StorageProviderContractTest {

    /** Persisted field names, see {@link Queries}. */
    private static final String ID = "_id";

    private static final String VERSION = "version";
    private static final String STATE = "state";
    private static final String TYPE = "type";
    private static final String PARAMS = "params";
    private static final String MAX_TIMEOUT_MS = "max_timeout_ms";
    private static final String CREATED_AT = "created_at";
    private static final String SCHEDULED_AT = "scheduled_at";
    private static final String CLAIMED_AT = "claimed_at";
    private static final String CLAIMED_UNTIL = "claimed_until";
    private static final String CLAIM_ID = "claim_id";
    private static final String ATTEMPTS = "attempts";
    private static final String LAST_ERROR = "last_error";

    private static @Nullable EmbeddedMongod mongo;

    private final StorageInspector inspector = new MongoStorageInspector();

    @BeforeAll
    static void startMongod() {
        mongo = EmbeddedMongod.start("slim-job-runner-test");
    }

    @AfterAll
    static void stopMongod() {
        if (mongo != null) {
            mongo.close();
        }
    }

    @Override
    protected StorageProvider createProvider(final String nodeId) {
        return new MongoStorageProvider(nodeId, jobs());
    }

    @Override
    protected StorageInspector inspector() {
        return inspector;
    }

    // ------------------------------------------------- mongo specific tests

    @Test
    void newJobStoresServerTimestampsAndOptions() {
        final var before = Instant.now();
        final var id = newJob(Duration.ofMinutes(5));
        final var after = Instant.now();

        final var stored = rawJob(id);
        final var createdAt = requireNonNull(stored.getDate(CREATED_AT)).toInstant();

        assertRecent(before, after, createdAt);
        assertEquals(1, stored.getInteger(VERSION));
        assertEquals("SCHEDULED", stored.getString(STATE));
        assertEquals("test-job", stored.getString(TYPE));
        assertEquals(Map.of("key", "value"), stored.get(PARAMS));
        assertEquals(MAX_TIMEOUT.toMillis(), stored.getLong(MAX_TIMEOUT_MS));
        assertEquals(0, stored.getInteger(ATTEMPTS));
    }

    @Test
    void paramsArePersistedAsBsonValues() {
        final var params = new LinkedHashMap<String, Object>();
        params.put("string", "value");
        params.put("int", 42);
        params.put("long", 42L);
        params.put("double", 4.2);
        params.put("boolean", true);
        params.put("null", null);
        params.put("document", Map.of("key", "value"));
        params.put("array", List.of(1, 2));

        final var id =
                storage().newJob(Duration.ZERO, new JobDetails("params-job", params), options());
        final var stored = requireNonNull(rawJob(id).get(PARAMS, Document.class));

        assertInstanceOf(Integer.class, stored.get("int"));
        assertInstanceOf(Long.class, stored.get("long"));
        assertInstanceOf(Double.class, stored.get("double"));
        assertInstanceOf(Boolean.class, stored.get("boolean"));
        assertInstanceOf(Document.class, stored.get("document"));
        assertInstanceOf(List.class, stored.get("array"));
        assertTrue(stored.containsKey("null"));
        assertNull(stored.get("null"));
    }

    @Test
    void errorsArePersistedVerbatim() {
        final var failed = newJob(Duration.ZERO);
        final var rescheduled = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(10);

        storage().markFailed(failed, "$$NOW");
        storage().markRescheduled(rescheduled, "$sum", Duration.ZERO);

        assertEquals("$$NOW", rawJob(failed).getString(LAST_ERROR));
        assertEquals("$sum", rawJob(rescheduled).getString(LAST_ERROR));
    }

    @Test
    void claimStampsClaimedAtAndCompletionIncrementsVersion() {
        final var id = newJob(Duration.ZERO);

        storage().fetchDueAndClaim(10);
        final var claimed = rawJob(id);
        assertEquals(2, claimed.getInteger(VERSION));
        final var claimedAt = requireNonNull(claimed.getDate(CLAIMED_AT)).getTime();
        final var claimedUntil = requireNonNull(claimed.getDate(CLAIMED_UNTIL)).getTime();
        assertEquals(
                MAX_TIMEOUT.toMillis(),
                claimedUntil - claimedAt,
                "the deadline uses the job timeout");

        storage().markSucceeded(id);
        assertEquals(3, rawJob(id).getInteger(VERSION));
        assertFalse(rawJob(id).containsKey(CLAIMED_UNTIL), "the deadline is cleared on completion");
    }

    @Test
    void claimMetadataIsPresentOnlyWhileProcessing() {
        final var released = newJob(Duration.ZERO);
        final var succeeded = newJob(Duration.ZERO);
        final var failed = newJob(Duration.ZERO);
        final var rescheduled = newJob(Duration.ZERO);
        final var requeued = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(10);

        final var claimed = List.of(released, succeeded, failed, rescheduled, requeued);
        for (final var id : claimed) {
            final var stored = rawJob(id);
            assertInstanceOf(ObjectId.class, stored.get(CLAIM_ID), "claim id is stamped");
            assertNotNull(stored.getDate(CLAIMED_UNTIL), "claim deadline is stamped");
        }

        storage().release(released);
        storage().markSucceeded(succeeded);
        storage().markFailed(failed, "failure");
        storage().markRescheduled(rescheduled, "retry", Duration.ofMinutes(1));
        inspector().ageClaim(requeued, MAX_TIMEOUT.multipliedBy(2));
        assertEquals(1, storage().requeueOrphanedJobs());

        for (final var id : claimed) {
            final var stored = rawJob(id);
            assertFalse(stored.containsKey(CLAIM_ID), "claim id is cleared: " + id);
            assertFalse(stored.containsKey(CLAIMED_UNTIL), "claim deadline is cleared: " + id);
        }
    }

    @Test
    void malformedIdIsReportedAsNotFound() {
        assertThrows(StorageException.class, () -> storage().release("not-an-object-id"));
    }

    @Test
    void expiredClaimIsRequeuedByTheServerClock() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(10);
        inspector().ageClaim(id, MAX_TIMEOUT.multipliedBy(2));
        final var before = Instant.now();

        assertEquals(1, storage().requeueOrphanedJobs());

        final var stored = rawJob(id);
        assertRecent(
                before, Instant.now(), requireNonNull(stored.getDate(SCHEDULED_AT)).toInstant());
        assertEquals(3, stored.getInteger(VERSION));
        assertEquals("job re-queued after processing timeout", stored.getString(LAST_ERROR));
    }

    @Test
    void concurrentBatchClaimsHandOutEachJobExactlyOnce() throws Exception {
        final var expected = new HashSet<String>();
        for (int i = 0; i < 40; i++) {
            expected.add(newJob(Duration.ZERO));
        }

        final var claimed = new ArrayList<String>();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var tasks =
                    List.of(
                            executor.submit(() -> claimAll(storage())),
                            executor.submit(() -> claimAll(otherNode())));
            for (final var task : tasks) {
                claimed.addAll(task.get());
            }
        }

        assertEquals(claimed.size(), Set.copyOf(claimed).size(), "no job is handed out twice");
        assertEquals(expected, Set.copyOf(claimed), "every due job is handed out");
    }

    @Test
    void concurrentBatchClaimsOnOneProviderHandOutEachJobExactlyOnce() throws Exception {
        for (int trial = 0; trial < 5; trial++) {
            jobs().deleteMany(new Document());
            final var expected = new HashSet<String>();
            for (int i = 0; i < 400; i++) {
                expected.add(newJob(Duration.ZERO));
            }

            final var claimed = new ArrayList<String>();
            final var gate = new CountDownLatch(1);
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                final var tasks =
                        List.of(
                                executor.submit(
                                        () -> {
                                            gate.await();
                                            return claimAll(storage(), 20);
                                        }),
                                executor.submit(
                                        () -> {
                                            gate.await();
                                            return claimAll(storage(), 13);
                                        }));
                gate.countDown();
                for (final var task : tasks) {
                    claimed.addAll(task.get());
                }
            }

            assertEquals(
                    claimed.size(),
                    Set.copyOf(claimed).size(),
                    "trial " + trial + ": a job was handed out twice");
            assertEquals(
                    expected,
                    Set.copyOf(claimed),
                    "trial " + trial + ": every due job is handed out");
        }
    }

    /** Claims in small batches until the storage runs dry. */
    private static List<String> claimAll(final StorageProvider provider) {
        return claimAll(provider, 7);
    }

    private static List<String> claimAll(final StorageProvider provider, final int batchSize) {
        final var claimed = new ArrayList<String>();
        for (var batch = provider.fetchDueAndClaim(batchSize); !batch.isEmpty(); ) {
            batch.forEach(job -> claimed.add(job.id()));
            batch = provider.fetchDueAndClaim(batchSize);
        }
        return claimed;
    }

    // --------------------------------------------------------------- helpers

    private static MongoCollection<Document> jobs() {
        return requireNonNull(mongo).jobs();
    }

    private static Document rawJob(final String id) {
        final var stored = jobs().find(Filters.eq(ID, new ObjectId(id))).first();
        assertNotNull(stored, () -> "job " + id + " is not stored");
        return requireNonNull(stored);
    }

    private static final class MongoStorageInspector implements StorageInspector {

        @Override
        public void clear() {
            jobs().deleteMany(new Document());
        }

        @Override
        public void ageClaim(final String id, final Duration age) {
            final var claimedAt = Instant.now().minus(age);
            final var maxTimeout = requireNonNull(rawJob(id).getLong(MAX_TIMEOUT_MS));
            setDate(id, CLAIMED_AT, claimedAt);
            setDate(id, CLAIMED_UNTIL, claimedAt.plusMillis(maxTimeout));
        }

        @Override
        public void setScheduledAt(final String id, final Instant scheduledAt) {
            setDate(id, SCHEDULED_AT, scheduledAt);
        }

        private static void setDate(final String id, final String field, final Instant value) {
            jobs().updateOne(
                            Filters.eq(ID, new ObjectId(id)),
                            new Document("$set", new Document(field, Date.from(value))));
        }
    }
}
