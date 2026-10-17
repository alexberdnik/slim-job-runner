package uk.co.berdnik.slimjobrunner.core;

import java.time.Duration;
import org.jspecify.annotations.Nullable;

public record JobOptions(@Nullable Integer maxRetries, @Nullable Duration maxTimeout) {
    public static final JobOptions DEFAULT = new JobOptions(null, null);
}
