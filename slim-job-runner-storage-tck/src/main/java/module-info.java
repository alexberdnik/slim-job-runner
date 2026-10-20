import org.jspecify.annotations.NullMarked;

@NullMarked
module uk.co.berdnik.slimjobrunner.store.tck {
    requires transitive org.jspecify;
    requires transitive org.junit.jupiter.api;
    requires transitive uk.co.berdnik.slimjobrunner.core;

    exports uk.co.berdnik.slimjobrunner.store.tck;
}
