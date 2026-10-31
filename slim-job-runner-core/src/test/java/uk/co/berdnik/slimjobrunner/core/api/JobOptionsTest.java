package uk.co.berdnik.slimjobrunner.core.api;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import org.junit.jupiter.api.Test;

final class JobOptionsTest {

    @Test
    void rejectsNegativeMaxRetries() {
        assertThrows(
                IllegalArgumentException.class, () -> new JobOptions(-1, Duration.ofSeconds(1)));
    }

    @Test
    void rejectsNegativeMaxTimeout() {
        assertThrows(
                IllegalArgumentException.class, () -> new JobOptions(1, Duration.ofSeconds(-1)));
    }
}
