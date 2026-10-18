package uk.co.berdnik.slimjobrunner.core.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobScheduler;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

final class DispatchLoopTaskTest {

    private final StorageProvider storage = mock();
    private final JobProcessor jobProcessor = mock();
    private final Signal jobAdded = mock();

    private final ManualExecutor executor = new ManualExecutor();
    private final Semaphore slots = new Semaphore(2);
    private final DispatchLoopTask task =
            new DispatchLoopTask(
                    executor, storage, jobProcessor, jobAdded, slots, Duration.ZERO, 0);

    @Test
    void submitsFetchedJobs() {
        final var job1 = job("1");
        final var job2 = job("2");

        when(storage.fetchDueAndClaim(eq(2), any())).thenReturn(List.of(job1, job2));

        final var submitted = task.dispatch();

        assertEquals(2, submitted);
        assertEquals(2, executor.queuedTasks());
        verify(storage).fetchDueAndClaim(eq(2), any());
    }

    @Test
    void restoresSlotAfterProcessingCompletes() {
        final var job = job("1");

        when(storage.fetchDueAndClaim(eq(2), any())).thenReturn(List.of(job));

        task.dispatch();

        assertEquals(1, slots.availablePermits());

        executor.runNext();

        verify(jobProcessor).processJob(job);
        assertEquals(2, slots.availablePermits());
    }

    @Test
    void releasesJobWhenExecutorRejectsIt() {
        final Executor rejectingExecutor =
                command -> {
                    throw new RejectedExecutionException();
                };

        final var task =
                new DispatchLoopTask(
                        rejectingExecutor,
                        storage,
                        jobProcessor,
                        jobAdded,
                        new JobScheduler.Options(2, Duration.ZERO, Duration.ZERO, Duration.ZERO));

        final var job = job("1");
        when(storage.fetchDueAndClaim(eq(2), any())).thenReturn(List.of(job));

        final int submitted = task.dispatch();

        assertEquals(0, submitted);
        verify(storage).release(job.id());
        assertEquals(2, slots.availablePermits());
    }

    @Test
    void restoresSlotWhenProcessorThrows() {
        final var job = job("1");

        when(storage.fetchDueAndClaim(eq(2), any())).thenReturn(List.of(job));

        doThrow(new RuntimeException("processing failed")).when(jobProcessor).processJob(job);

        task.dispatch();

        assertThrows(RuntimeException.class, executor::runNext);

        assertEquals(2, slots.availablePermits());
    }

    @Test
    void restoresAllSlotsWhenStorageFails() {
        when(storage.fetchDueAndClaim(eq(2), any()))
                .thenThrow(new RuntimeException("storage unavailable"));

        final int submitted = task.dispatch();

        assertEquals(0, submitted);
        assertEquals(2, slots.availablePermits());
        assertEquals(0, executor.queuedTasks());
    }

    private static Job job(final String id) {
        final var job = mock(Job.class);
        when(job.id()).thenReturn(id);
        return job;
    }

    private static final class ManualExecutor implements Executor {
        private final Queue<Runnable> tasks = new ArrayDeque<>();

        @Override
        public void execute(final Runnable command) {
            tasks.add(command);
        }

        void runNext() {
            final var task = tasks.poll();
            if (task == null) {
                throw new AssertionError("No task submitted");
            }
            task.run();
        }

        int queuedTasks() {
            return tasks.size();
        }
    }
}
