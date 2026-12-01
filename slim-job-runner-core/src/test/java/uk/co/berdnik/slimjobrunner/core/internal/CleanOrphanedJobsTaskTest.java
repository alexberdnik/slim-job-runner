package uk.co.berdnik.slimjobrunner.core.internal;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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
                                10,
                                Duration.ofMillis(10),
                                Duration.ofSeconds(1),
                                Duration.ofMillis(10)));
        task.cleanOrphanedJobs();

        verify(storage, timeout(1000).atLeastOnce()).requeueOrphanedJobs();
    }

    @Test
    void runCleansUntilInterrupted() throws Exception {
        when(storage.requeueOrphanedJobs())
                .thenThrow(new RuntimeException("storage failed"))
                .thenReturn(1);

        final var task =
                new CleanOrphanedJobsTask(
                        storage,
                        new JobScheduler.Options(
                                10, Duration.ofMillis(10), Duration.ZERO, Duration.ofMillis(10)));
        final var worker = Thread.ofVirtual().start(task);
        try {
            verify(storage, timeout(1000).atLeast(2)).requeueOrphanedJobs();
        } finally {
            worker.interrupt();
            worker.join(1000);
        }

        assertFalse(worker.isAlive());
    }
}
