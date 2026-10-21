package uk.co.berdnik.slimjobrunner.store.mongo;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import de.flapdoodle.commons.reverse.TransitionWalker.ReachedState;
import de.flapdoodle.embed.mongo.distribution.Version;
import de.flapdoodle.embed.mongo.transitions.Mongod;
import de.flapdoodle.embed.mongo.transitions.RunningMongodProcess;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.tck.StorageInspector;
import uk.co.berdnik.slimjobrunner.store.tck.StorageProviderContractTest;
import uk.co.berdnik.slimjobrunner.store.tck.StoredJob;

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
    private static final String CLAIMED_BY = "claimed_by";
    private static final String ATTEMPTS = "attempts";
    private static final String LAST_ERROR = "last_error";

    private static @Nullable ReachedState<RunningMongodProcess> mongod;
    private static @Nullable MongoClient client;
    private static @Nullable MongoCollection<Document> jobs;

    private final StorageInspector inspector = new MongoStorageInspector();

    @BeforeAll
    static void startMongod() {
        pinArchLinuxPlatform();
        mongod = Mongod.instance().start(Version.Main.V8_3);
        client = MongoClients.create("mongodb://" + mongod.current().getServerAddress());
        final MongoDatabase database = client.getDatabase("slim-job-runner-test");
        database.drop();
        jobs = database.getCollection("jobs");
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

    @Override
    protected StorageProvider createProvider(final String nodeId) {
        return new MongoStorageProvider(nodeId, jobs());
    }

    @Override
    protected StorageInspector inspector() {
        return inspector;
    }

    // ------------------------------------------------------- mongod specifics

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
    void claimStampsClaimedAtAndCompletionIncrementsVersion() {
        final var id = newJob(Duration.ZERO);

        storage().fetchDueAndClaim(10);
        final var claimed = rawJob(id);
        assertEquals(2, claimed.getInteger(VERSION));
        assertNotNull(claimed.getDate(CLAIMED_AT), "the claim time is persisted");
        assertFalse(claimed.containsKey("claimed_until"), "the deadline is not persisted");

        storage().markSucceeded(id);
        assertEquals(3, rawJob(id).getInteger(VERSION));
    }

    @Test
    void expiredClaimIsRequeuedByTheServerClock() {
        final var id = newJob(Duration.ZERO);
        storage().fetchDueAndClaim(10);
        inspector().expireClaim(id, Instant.now().minusSeconds(1));
        final var before = Instant.now();

        assertEquals(1, storage().requeueOrphanedJobs());

        final var stored = rawJob(id);
        assertRecent(
                before, Instant.now(), requireNonNull(stored.getDate(SCHEDULED_AT)).toInstant());
        assertEquals(3, stored.getInteger(VERSION));
        assertEquals("job re-queued after processing timeout", stored.getString(LAST_ERROR));
    }

    // --------------------------------------------------------------- helpers

    private static MongoCollection<Document> jobs() {
        return requireNonNull(jobs);
    }

    private static Document rawJob(final String id) {
        final var stored = jobs().find(Filters.eq(ID, new ObjectId(id))).first();
        assertNotNull(stored, () -> "job " + id + " is not stored");
        return requireNonNull(stored);
    }

    private static final class MongoStorageInspector implements StorageInspector {

        @Override
        public @Nullable StoredJob find(final String id) {
            if (!ObjectId.isValid(id)) {
                return null;
            }
            final var stored = jobs().find(Filters.eq(ID, new ObjectId(id))).first();
            return stored == null ? null : snapshot(stored);
        }

        @Override
        public List<StoredJob> findAll() {
            return jobs().find().map(MongoStorageInspector::snapshot).into(new ArrayList<>());
        }

        @Override
        public void clear() {
            jobs().deleteMany(new Document());
        }

        @Override
        public void expireClaim(final String id, final Instant expiredAt) {
            final var stored = jobs().find(Filters.eq(ID, new ObjectId(id))).first();
            if (stored == null) {
                return;
            }
            // the provider derives the deadline as claimed_at + max_timeout_ms
            setDate(id, CLAIMED_AT, expiredAt.minusMillis(stored.getLong(MAX_TIMEOUT_MS)));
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

        private static StoredJob snapshot(final Document stored) {
            return new StoredJob(
                    stored.getObjectId(ID).toHexString(),
                    StoredJob.State.valueOf(stored.getString(STATE)),
                    requireNonNull(stored.getDate(CREATED_AT)).toInstant(),
                    instant(stored.getDate(SCHEDULED_AT)),
                    claimDeadline(stored),
                    stored.getString(CLAIMED_BY),
                    stored.getInteger(ATTEMPTS),
                    stored.getString(LAST_ERROR));
        }

        /** {@code claimed_at + max_timeout_ms}, the deadline the provider compares against. */
        private static @Nullable Instant claimDeadline(final Document stored) {
            final var claimedAt = instant(stored.getDate(CLAIMED_AT));
            return claimedAt == null ? null : claimedAt.plusMillis(stored.getLong(MAX_TIMEOUT_MS));
        }

        private static @Nullable Instant instant(final @Nullable Date date) {
            return date == null ? null : date.toInstant();
        }
    }
}
