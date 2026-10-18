package uk.co.berdnik.slimjobrunner.core.api;

import java.time.Duration;

public interface BackoffPolicy {
    Duration delayFor(int attempt);
}
