import org.jspecify.annotations.NullMarked;

@NullMarked
module uk.co.berdnik.slimjobrunner.store.mongo {
    requires transitive org.jspecify;
    requires transitive uk.co.berdnik.slimjobrunner.core;
    requires org.mongodb.driver.sync.client;
    requires org.mongodb.bson;
    requires org.mongodb.driver.core;

    exports uk.co.berdnik.slimjobrunner.store.mongo;
}
