import org.jspecify.annotations.NullMarked;

@NullMarked
module uk.co.berdnik.slimjobrunner.spi.inmemory {
    requires transitive org.jspecify;
    requires transitive uk.co.berdnik.slimjobrunner.core;

    exports uk.co.berdnik.slimjobrunner.spi.inmemory;

    provides uk.co.berdnik.slimjobrunner.core.spi.StorageProvider with
            uk.co.berdnik.slimjobrunner.spi.inmemory.InMemoryStorageProvider;
}
