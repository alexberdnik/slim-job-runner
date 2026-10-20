package uk.co.berdnik.slimjobrunner.store.tck;

import java.time.Instant;
import org.jspecify.annotations.Nullable;

/**
 * Storage independent snapshot of one stored job.
 *
 * <p>Produced by {@link StorageInspector} so that the contract suite can assert on lifecycle fields
 * without knowing how a provider stores them.
 *
 * @param id unique job id.
 * @param state lifecycle state.
 * @param createdAt time the job was created.
 * @param scheduledAt time the job is due, {@code null} once the job is completed.
 * @param claimedUntil claim deadline, {@code null} while the job is not claimed.
 * @param claimedBy node holding the claim, {@code null} while the job is not claimed.
 * @param attempts number of attempts started or finished so far.
 * @param lastError error of the last failed attempt, {@code null} when there is none.
 */
public record StoredJob(
        String id,
        State state,
        Instant createdAt,
        @Nullable Instant scheduledAt,
        @Nullable Instant claimedUntil,
        @Nullable String claimedBy,
        int attempts,
        @Nullable String lastError) {

    /** Lifecycle state of a stored job. */
    public enum State {
        SCHEDULED,
        PROCESSING,
        SUCCEEDED,
        FAILED;

        public boolean isTerminal() {
            return this == SUCCEEDED || this == FAILED;
        }
    }

    public boolean isTerminal() {
        return state.isTerminal();
    }
}
