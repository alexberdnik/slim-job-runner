import org.jspecify.annotations.NullMarked;

@NullMarked
module ok.co.berdnik.slimjobrunner.core {
    requires transitive org.jspecify;

    exports uk.co.berdnik.slimjobrunner.core.spi;
    exports uk.co.berdnik.slimjobrunner.core.api;
}
