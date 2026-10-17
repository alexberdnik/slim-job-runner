package uk.co.berdnik.slimjobrunner.core.spi;

import java.time.Duration;
import java.util.List;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.JobDetails;
import uk.co.berdnik.slimjobrunner.core.JobOptions;

public interface StorageProvider {
    String saveNew(Duration delay, JobDetails details, JobOptions options);

    @Nullable Job findById(String id);

    List<Job> fetchDueAndClaim(int limit);

    boolean markSucceeded(String id);

    boolean markFailed(String id, String error);

    boolean markRescheduled(String id, String error, Duration retryDelay);

    int requeueOrphanedJobs();
}
