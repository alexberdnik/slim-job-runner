package uk.co.berdnik.slimjobrunner.core.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

final class FixedListBackoffPolicyTest {

    private final FixedListBackoffPolicy policy = new FixedListBackoffPolicy();

    @ParameterizedTest(name = "attempt {0} -> {1}")
    @CsvSource({
        "1,  PT1S",
        "2,  PT2S",
        "3,  PT3S",
        "4,  PT5S",
        "5,  PT10S",
        "6,  PT30S",
        "7,  PT1M",
        "8,  PT2M",
        "9,  PT5M",
        "10, PT10M"
    })
    void returnsConfiguredDelayForKnownAttempt(final int attempt, final Duration expected) {
        assertEquals(expected, policy.delayFor(attempt));
    }

    @ParameterizedTest(name = "attempt {0} clamps to last delay")
    @ValueSource(ints = {11, 12, 100, 1000, Integer.MAX_VALUE})
    void clampsAboveListSizeToLastDelay(final int attempt) {
        assertEquals(Duration.ofMinutes(10), policy.delayFor(attempt));
    }

    @ParameterizedTest(name = "attempt {0} clamps to first delay")
    @ValueSource(ints = {0, -1, -100, Integer.MIN_VALUE})
    void clampsNonPositiveAttemptToFirstDelay(final int attempt) {
        assertEquals(Duration.ofSeconds(1), policy.delayFor(attempt));
    }

    @Test
    void neverReturnsNull() {
        for (var attempt = -5; attempt <= 20; attempt++) {
            assertNotNull(policy.delayFor(attempt), "attempt " + attempt);
        }
    }

    @Test
    void alwaysReturnsStrictlyPositiveDuration() {
        for (var attempt = -5; attempt <= 20; attempt++) {
            final var d = policy.delayFor(attempt);
            assertTrue(d.compareTo(Duration.ZERO) > 0, "attempt " + attempt + " -> " + d);
        }
    }

    @Test
    void delaysAreNonDecreasingForValidAttempts() {
        var previous = Duration.ZERO;
        for (var attempt = 1; attempt <= 10; attempt++) {
            final var current = policy.delayFor(attempt);
            assertTrue(
                    current.compareTo(previous) >= 0,
                    "attempt " + attempt + " (" + current + ") < previous (" + previous + ")");
            previous = current;
        }
    }

    @Test
    void isDeterministic() {
        for (var attempt = -3; attempt <= 15; attempt++) {
            assertEquals(policy.delayFor(attempt), policy.delayFor(attempt), "attempt " + attempt);
        }
    }

    @Test
    void clampsAtBoundaryBetweenConfiguredAndOverflow() {
        assertEquals(Duration.ofMinutes(10), policy.delayFor(10));
        assertEquals(Duration.ofMinutes(10), policy.delayFor(11));
    }

    @Test
    void clampsAtBoundaryBetweenInvalidAndFirstValid() {
        assertEquals(Duration.ofSeconds(1), policy.delayFor(0));
        assertEquals(Duration.ofSeconds(1), policy.delayFor(1));
    }
}
