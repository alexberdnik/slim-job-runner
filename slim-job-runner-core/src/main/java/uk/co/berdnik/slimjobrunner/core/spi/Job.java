package uk.co.berdnik.slimjobrunner.core.spi;

import java.time.Instant;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.JobDetails;
import uk.co.berdnik.slimjobrunner.core.JobOptions;

public interface Job {
    String id();

    String type();

    State state();

    JobDetails details();

    JobOptions options();

    Instant createdAt();

    Instant scheduledAt();

    Instant updatedAt();

    @Nullable Instant claimedAt();

    @Nullable String claimedBy();

    int attempts();

    @Nullable String lastError();

    enum State {
        SCHEDULED,
        PROCESSING,
        SUCCEEDED,
        FAILED
    }
}
