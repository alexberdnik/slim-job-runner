package uk.co.berdnik.slimjobrunner.core.spi;

import java.time.Duration;
import java.util.List;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;

public interface StorageProvider {

    String newJob(Duration delay, JobDetails details, JobOptions options);

    @Nullable Job findById(String id);

    List<Job> fetchDueAndClaim(int limit, Duration claimTimeout);

    void release(String id);

    void markSucceeded(String id);

    void markFailed(String id, String error);

    void markRescheduled(String id, String error, Duration retryDelay);

    int requeueOrphanedJobs(Duration claimTimeout);
}
