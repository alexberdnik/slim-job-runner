package uk.co.berdnik.slimjobrunner.core.internal;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.JobScheduler;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

final class CleanOrphanedJobsTaskTest {
    private final StorageProvider storage = mock();

    @Test
    void requeuesOrphanedJobsWithDoubleTheProcessingTimeout() {
        final var task =
                new CleanOrphanedJobsTask(
                        storage,
                        new JobScheduler.Options(
                                10, Duration.ZERO, Duration.ofSeconds(1), Duration.ZERO));
        task.cleanOrphanedJobs();

        verify(storage, timeout(1000).atLeastOnce()).requeueOrphanedJobs(Duration.ofSeconds(2));
    }
}
