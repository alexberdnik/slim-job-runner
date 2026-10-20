package uk.co.berdnik.slimjobrunner.core.spi;

import java.time.Duration;
import java.util.List;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;

/**
 * Storage of scheduled jobs.
 *
 * <p>Implementations are verified against the storage contract suite in {@code
 * uk.co.berdnik.slimjobrunner.store.tck.StorageProviderContractTest}.
 */
public interface StorageProvider {

    String newJob(Duration delay, JobDetails details, JobOptions options);

    @Nullable Job findById(String id);

    List<Job> fetchDueAndClaim(int limit);

    /**
     * Release the job because job runner didn't have a capacity to run it.
     *
     * @param id job id.
     */
    void release(String id);

    /**
     * Successfully complete the job. Storage may complete the job even if its lease expired, and it
     * is currently processed by another node. Increments attempts counter.
     *
     * @param id job id.
     */
    void markSucceeded(String id);

    /**
     * Complete the job and mark it as failed. Storage may complete the job even if its lease
     * expired, and it is currently processed by another node. Increments attempts counter.
     *
     * @param id job id.
     */
    void markFailed(String id, String error);

    /**
     * Reschedule the job. Increments attempts counter.
     *
     * @param id job id.
     */
    void markRescheduled(String id, String error, Duration retryDelay);

    /** Requeue orphaned jobs. Increments attempts counter. */
    int requeueOrphanedJobs();
}
