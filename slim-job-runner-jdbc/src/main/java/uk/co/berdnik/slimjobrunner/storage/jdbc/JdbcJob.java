package uk.co.berdnik.slimjobrunner.storage.jdbc;

import java.time.Instant;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;

public record JdbcJob(
        String id,
        int version,
        State state,
        JobDetails details,
        JobOptions options,
        Instant createdAt,
        @Nullable Instant scheduledAt,
        Instant updatedAt,
        @Nullable Instant claimedAt,
        @Nullable Instant claimedUntil,
        @Nullable String claimedBy,
        int attempts,
        @Nullable String lastError)
        implements Job {

    public enum State {
        SCHEDULED,
        PROCESSING,
        SUCCEEDED,
        FAILED
    }
}
