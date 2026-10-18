package uk.co.berdnik.slimjobrunner.core;

import java.time.Duration;

public record JobOptions(int maxRetries, Duration maxTimeout) {
    public static final JobOptions DEFAULT = new JobOptions(10, Duration.ofMinutes(1));
}
