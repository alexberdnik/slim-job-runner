package uk.co.berdnik.slimjobrunner.store.mongo;

import static java.util.Objects.requireNonNull;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import java.util.Set;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.tck.JobSchedulerContractTest;

/** Runs the scheduler contract against {@link MongoStorageProvider} and a real {@code mongod}. */
final class MongoJobSchedulerTest extends JobSchedulerContractTest {

    /** Lifecycle states a job never leaves. */
    private static final Set<String> TERMINAL_STATES = Set.of("SUCCEEDED", "FAILED");

    private static @Nullable EmbeddedMongod mongo;

    @BeforeAll
    static void startMongod() {
        mongo = EmbeddedMongod.start("slim-job-runner-scheduler-test");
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
    protected void clearStorage() {
        jobs().deleteMany(new Document());
    }

    /** The provider keeps finished jobs as documents in a terminal state. */
    @Override
    protected boolean isFinished(final String id) {
        if (!ObjectId.isValid(id)) {
            return false;
        }
        final var stored = jobs().find(Filters.eq("_id", new ObjectId(id))).first();
        return stored == null || TERMINAL_STATES.contains(stored.getString("state"));
    }

    private static MongoCollection<Document> jobs() {
        return requireNonNull(mongo).jobs();
    }
}
