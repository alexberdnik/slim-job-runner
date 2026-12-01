package uk.co.berdnik.slimjobrunner.core.api;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

final class JobSchedulerTest {

    private static final Duration VALID = Duration.ofSeconds(1);

    @Test
    void optionsRejectInvalidValues() {
        final var negative = Duration.ofSeconds(-1);
        assertAll(
                () -> assertInvalid(0, VALID, VALID, VALID),
                () -> assertInvalid(1, Duration.ZERO, VALID, VALID),
                () -> assertInvalid(1, negative, VALID, VALID),
                () -> assertInvalid(1, VALID, negative, VALID),
                () -> assertInvalid(1, VALID, VALID, Duration.ZERO),
                () -> assertInvalid(1, VALID, VALID, negative));
    }

    @Test
    void optionsAllowZeroShutdownTimeout() {
        final var options = new JobScheduler.Options(1, VALID, Duration.ZERO, VALID);

        assertEquals(Duration.ZERO, options.shutdownTimeout());
    }

    private static void assertInvalid(
            final int maxConcurrentJobs,
            final Duration pollInterval,
            final Duration shutdownTimeout,
            final Duration cleanupInterval) {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new JobScheduler.Options(
                                maxConcurrentJobs, pollInterval, shutdownTimeout, cleanupInterval));
    }

    @Test
    void createBuildsSchedulerAndOneArgumentScheduleUsesDefaultOptions() {
        final var storage = mock(StorageProvider.class);
        final var defaultOptions = new JobOptions(3, Duration.ofSeconds(30));
        final var details = new JobDetails("test-job", Map.of());
        when(storage.newJob(Duration.ZERO, details, defaultOptions)).thenReturn("job-id");
        when(storage.fetchDueAndClaim(anyInt())).thenReturn(List.of());

        final var scheduler =
                JobScheduler.create(
                        storage,
                        (type, params) -> {},
                        Runnable::run,
                        attempt -> Duration.ZERO,
                        defaultOptions,
                        new JobScheduler.Options(
                                1, Duration.ofHours(1), Duration.ZERO, Duration.ofHours(1)));
        try {
            scheduler.start();
            assertEquals("job-id", scheduler.schedule(details));
        } finally {
            scheduler.close();
        }

        verify(storage).newJob(Duration.ZERO, details, defaultOptions);
    }
}
