package uk.co.berdnik.slimjobrunner.core.api;

import java.time.Duration;

public interface BackoffPolicy {
    /** 1s, 2s, 3s, 5s, 10s, 30s, 1m, 2m, 5m, then 10m for every later retry. */
    BackoffPolicy DEFAULT = BackoffPolicy::defaultDelay;

    /**
     * Delay before a retry.
     *
     * @param attempt 1-based retry number.
     */
    Duration delayFor(int attempt);

    private static Duration defaultDelay(final int attempt) {
        return switch (attempt) {
            case 2 -> Duration.ofSeconds(2);
            case 3 -> Duration.ofSeconds(3);
            case 4 -> Duration.ofSeconds(5);
            case 5 -> Duration.ofSeconds(10);
            case 6 -> Duration.ofSeconds(30);
            case 7 -> Duration.ofMinutes(1);
            case 8 -> Duration.ofMinutes(2);
            case 9 -> Duration.ofMinutes(5);
            default -> attempt < 2 ? Duration.ofSeconds(1) : Duration.ofMinutes(10);
        };
    }
}
