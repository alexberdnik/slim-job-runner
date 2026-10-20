package uk.co.berdnik.slimjobrunner.store.inmemory;

import java.time.Instant;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;

public record InMemoryJob(
        String id,
        JobState state,
        JobDetails details,
        JobOptions options,
        Instant createdAt,
        @Nullable Instant scheduledAt,
        Instant updatedAt,
        @Nullable Instant claimedUntil,
        @Nullable String claimedBy,
        int attempts,
        @Nullable String lastError)
        implements Job {
    public enum JobState {
        SCHEDULED,
        PROCESSING,
        SUCCEEDED,
        FAILED;

        public boolean isTerminal() {
            return this == SUCCEEDED || this == FAILED;
        }
    }
}
