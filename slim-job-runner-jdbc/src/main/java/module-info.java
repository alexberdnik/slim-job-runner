import org.jspecify.annotations.NullMarked;

@NullMarked
module uk.co.berdnik.slimjobrunner.store.jdbc {
    requires transitive org.jspecify;
    requires transitive uk.co.berdnik.slimjobrunner.core;
    requires transitive java.sql;

    exports uk.co.berdnik.slimjobrunner.storage.jdbc;
}
