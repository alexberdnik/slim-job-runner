package uk.co.berdnik.slimjobrunner.core;

import java.time.Duration;

public interface JobScheduler {
    default String schedule(final JobDetails details) {
        return schedule(Duration.ZERO, details);
    }

    default String schedule(Duration delay, JobDetails details) {
        return schedule(delay, details, JobOptions.DEFAULT);
    }

    String schedule(Duration delay, JobDetails details, JobOptions options);
}
