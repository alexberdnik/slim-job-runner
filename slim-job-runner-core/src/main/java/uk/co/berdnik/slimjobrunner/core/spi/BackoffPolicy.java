package uk.co.berdnik.slimjobrunner.core.spi;

import java.time.Duration;

public interface BackoffPolicy {
    Duration delayFor(int attempt);
}
