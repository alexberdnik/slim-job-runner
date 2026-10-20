import org.jspecify.annotations.NullMarked;

@NullMarked
module uk.co.berdnik.slimjobrunner.store.inmemory {
    requires transitive org.jspecify;
    requires transitive uk.co.berdnik.slimjobrunner.core;

    exports uk.co.berdnik.slimjobrunner.store.inmemory;
}
