package uk.co.berdnik.slimjobrunner.core;

import java.time.Duration;
import org.jspecify.annotations.Nullable;

public interface JobScheduler extends AutoCloseable {
    void start();

    default String schedule(final JobDetails details) {
        return schedule(Duration.ZERO, details);
    }

    default String schedule(final Duration delay, final JobDetails details) {
        return schedule(delay, details, null);
    }

    String schedule(Duration delay, JobDetails details, @Nullable JobOptions options);

    @Override
    void close();

    record Options(
            int maxConcurrentJobs,
            Duration pollInterval,
            Duration processingTimeout,
            Duration cleanupInterval) {}
}
