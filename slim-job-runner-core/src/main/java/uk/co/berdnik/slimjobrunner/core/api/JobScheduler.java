package uk.co.berdnik.slimjobrunner.core.api;

import static java.util.Objects.requireNonNull;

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
            Duration cleanupInterval) {
        public Options {
            if (maxConcurrentJobs < 1) {
                throw new IllegalArgumentException("maxConcurrentJobs < 1");
            }
            if (requireNonNull(pollInterval, "pollInterval").isNegative()) {
                throw new IllegalArgumentException("pollInterval < 0");
            }
            if (requireNonNull(processingTimeout, "processingTimeout").isNegative()) {
                throw new IllegalArgumentException("processingTimeout < 0");
            }
            if (requireNonNull(cleanupInterval, "cleanupInterval").isNegative()) {
                throw new IllegalArgumentException("cleanupInterval < 0");
            }
        }
    }
}
