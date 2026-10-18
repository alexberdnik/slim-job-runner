package uk.co.berdnik.slimjobrunner.core.internal;

import java.time.Duration;
import java.util.List;
import uk.co.berdnik.slimjobrunner.core.api.BackoffPolicy;

public final class FixedListBackoffPolicy implements BackoffPolicy {
    private final List<Duration> delays =
            List.of(
                    Duration.ofSeconds(1),
                    Duration.ofSeconds(2),
                    Duration.ofSeconds(3),
                    Duration.ofSeconds(5),
                    Duration.ofSeconds(10),
                    Duration.ofSeconds(30),
                    Duration.ofMinutes(1),
                    Duration.ofMinutes(2),
                    Duration.ofMinutes(5),
                    Duration.ofMinutes(10));

    @Override
    public Duration delayFor(final int attempt) {
        final int index = Math.clamp(attempt, 1, delays.size()) - 1;
        return delays.get(index);
    }
}
