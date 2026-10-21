package uk.co.berdnik.slimjobrunner.store.mongo;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import de.flapdoodle.commons.reverse.TransitionWalker.ReachedState;
import de.flapdoodle.embed.mongo.distribution.Version;
import de.flapdoodle.embed.mongo.transitions.Mongod;
import de.flapdoodle.embed.mongo.transitions.RunningMongodProcess;
import org.bson.Document;

/** Embedded {@code mongod} and its {@code jobs} collection, shared by the mongo test classes. */
final class EmbeddedMongod implements AutoCloseable {

    private static final String JOBS_COLLECTION = "jobs";

    private final ReachedState<RunningMongodProcess> mongod;
    private final MongoClient client;
    private final MongoDatabase database;

    private EmbeddedMongod(
            final ReachedState<RunningMongodProcess> mongod,
            final MongoClient client,
            final MongoDatabase database) {
        this.mongod = mongod;
        this.client = client;
        this.database = database;
    }

    /** Starts a {@code mongod} whose database of the given name is dropped. */
    static EmbeddedMongod start(final String databaseName) {
        final var mongod = Mongod.instance().start(Version.Main.V8_3);
        final var client = MongoClients.create("mongodb://" + mongod.current().getServerAddress());
        final var database = client.getDatabase(databaseName);
        database.drop();
        return new EmbeddedMongod(mongod, client, database);
    }

    MongoCollection<Document> jobs() {
        return database.getCollection(JOBS_COLLECTION);
    }

    @Override
    public void close() {
        client.close();
        mongod.close();
    }
}
