package uk.co.berdnik.slimjobrunner.core.api;

import java.time.Duration;
import uk.co.berdnik.slimjobrunner.core.internal.FixedListBackoffPolicy;

public interface BackoffPolicy {
    BackoffPolicy DEFAULT = new FixedListBackoffPolicy();

    Duration delayFor(int attempt);
}
