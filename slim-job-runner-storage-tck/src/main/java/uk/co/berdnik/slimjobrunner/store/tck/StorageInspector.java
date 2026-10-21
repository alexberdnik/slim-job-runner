package uk.co.berdnik.slimjobrunner.store.tck;

import java.time.Duration;
import java.time.Instant;

/**
 * Gives the storage contract suite control over the jobs behind a {@code StorageProvider}.
 *
 * <p>Implementations are provided by the storage module under test and are the only place that
 * knows how jobs are stored. The suite uses them to manipulate the storage out of band (expire a
 * claim, move the scheduled time) and to clear it; job state is never read back from here.
 */
public interface StorageInspector {

    /** Removes all stored jobs. */
    void clear();

    /**
     * Pretends the job was claimed {@code age} ago, i.e. moves the start of its claim back in time.
     * Used to expire a claim, or to probe the claim deadline, without waiting.
     */
    void ageClaim(String id, Duration age);

    /** Overwrites the time the job is due at, e.g. to test claim ordering. */
    void setScheduledAt(String id, Instant scheduledAt);
}
