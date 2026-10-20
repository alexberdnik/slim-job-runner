package uk.co.berdnik.slimjobrunner.store.tck;

import java.time.Instant;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Gives the storage contract suite access to the jobs behind a {@code StorageProvider}.
 *
 * <p>Implementations are provided by the storage module under test and are the only place that
 * knows how jobs are stored and how to manipulate them out of band (expiring a claim, moving the
 * scheduled time).
 */
public interface StorageInspector {

    /** Snapshot of the stored job, or {@code null} when no such job is stored. */
    @Nullable StoredJob find(String id);

    /** Snapshots of all stored jobs. */
    List<StoredJob> findAll();

    /** Removes all stored jobs. */
    void clear();

    /** Moves the claim deadline of the job to {@code expiredAt}, as if its node had died. */
    void expireClaim(String id, Instant expiredAt);

    /** Overwrites the time the job is due at, e.g. to test claim ordering. */
    void setScheduledAt(String id, Instant scheduledAt);
}
