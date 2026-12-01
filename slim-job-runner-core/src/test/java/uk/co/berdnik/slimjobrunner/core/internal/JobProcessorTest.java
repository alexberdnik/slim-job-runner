package uk.co.berdnik.slimjobrunner.core.internal;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import uk.co.berdnik.slimjobrunner.core.api.BackoffPolicy;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobHandler;
import uk.co.berdnik.slimjobrunner.core.api.NonRetryableJobException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

final class JobProcessorTest {

    private static final String JOB_ID = "job-1";
    private static final String TYPE = "test-type";
    private static final Map<String, Object> PARAMS = Map.of("k", "v");

    private final StorageProvider storage = mock();
    private final JobHandler jobHandler = mock();
    private final BackoffPolicy backoffPolicy = mock();

    private final JobProcessor processor = new JobProcessor(storage, jobHandler, backoffPolicy);

    private static Job job(final int attempts, final int maxRetries) {
        final var job = mock(Job.class, RETURNS_DEEP_STUBS);
        when(job.id()).thenReturn(JOB_ID);
        when(job.attempts()).thenReturn(attempts);
        when(job.options().maxRetries()).thenReturn(maxRetries);
        when(job.details().type()).thenReturn(TYPE);
        when(job.details().params()).thenReturn(PARAMS);
        return job;
    }

    @Test
    void callsHandlerWithTypeAndParams() {
        final var job = job(0, 3);

        processor.processJob(job);

        verify(jobHandler).handle(TYPE, PARAMS);
    }

    @Test
    void marksJobSucceededOnHandlerSuccess() {
        final var job = job(0, 3);

        processor.processJob(job);

        verify(storage).markSucceeded(JOB_ID);
        verify(storage, never()).markFailed(any(), any());
        verify(storage, never()).markRescheduled(any(), any(), any());
        verifyNoInteractions(backoffPolicy);
    }

    @Test
    void markSucceededFailureIsSwallowed() {
        final var job = job(0, 3);
        doThrow(new RuntimeException("db down")).when(storage).markSucceeded(JOB_ID);

        assertDoesNotThrow(() -> processor.processJob(job));

        verify(jobHandler).handle(TYPE, PARAMS);
        verify(storage).markSucceeded(JOB_ID);
        verify(storage, never()).markFailed(any(), any());
        verify(storage, never()).markRescheduled(any(), any(), any());
    }

    // ------------------------------------------------------------------
    // NonRetryableJobException path
    // ------------------------------------------------------------------

    @Test
    void nonRetryableExceptionMarksJobFailedWithMessage() {
        final var job = job(1, 3);
        doThrow(new NonRetryableJobException("bad input")).when(jobHandler).handle(TYPE, PARAMS);

        processor.processJob(job);

        verify(storage).markFailed(JOB_ID, "bad input");
        verify(storage, never()).markSucceeded(any());
        verify(storage, never()).markRescheduled(any(), any(), any());
        verifyNoInteractions(backoffPolicy);
    }

    @Test
    void nonRetryableExceptionDoesNotRetryEvenWhenAttemptsRemain() {
        // attempts < maxRetries, but NonRetryableJobException must never reschedule
        final var job = job(0, 5);
        doThrow(new NonRetryableJobException("nope")).when(jobHandler).handle(TYPE, PARAMS);

        processor.processJob(job);

        verify(storage).markFailed(JOB_ID, "nope");
        verify(storage, never()).markRescheduled(any(), any(), any());
        verifyNoInteractions(backoffPolicy);
    }

    @Test
    void runtimeExceptionReschedulesWhenAttemptsBelowMaxRetries() {
        final var job = job(1, 3);
        doThrow(new RuntimeException("transient")).when(jobHandler).handle(TYPE, PARAMS);
        final var delay = Duration.ofSeconds(30);
        when(backoffPolicy.delayFor(2)).thenReturn(delay);

        processor.processJob(job);

        verify(storage).markRescheduled(JOB_ID, "transient", delay);
        verify(backoffPolicy).delayFor(2);
        verify(storage, never()).markFailed(any(), any());
        verify(storage, never()).markSucceeded(any());
    }

    @Test
    void runtimeExceptionWithNullMessageUsesRetryFallback() {
        final var job = job(1, 3);
        doThrow(new RuntimeException()).when(jobHandler).handle(TYPE, PARAMS);
        final var delay = Duration.ofSeconds(5);
        when(backoffPolicy.delayFor(2)).thenReturn(delay);

        processor.processJob(job);

        verify(storage).markRescheduled(JOB_ID, "job failed (will be retried)", delay);
    }

    @Test
    void runtimeExceptionReschedulesAtLastRetryBoundary() {
        // attempts == maxRetries - 1 -> still < maxRetries -> reschedule
        final var job = job(2, 3);
        doThrow(new RuntimeException("transient")).when(jobHandler).handle(TYPE, PARAMS);
        final var delay = Duration.ofMillis(500);
        when(backoffPolicy.delayFor(3)).thenReturn(delay);

        processor.processJob(job);

        verify(storage).markRescheduled(JOB_ID, "transient", delay);
        verify(storage, never()).markFailed(any(), any());
    }

    @Test
    void runtimeExceptionMarksFailedWhenAttemptsEqualMaxRetries() {
        final var job = job(3, 3);
        doThrow(new RuntimeException("boom")).when(jobHandler).handle(TYPE, PARAMS);

        processor.processJob(job);

        verify(storage).markFailed(JOB_ID, "boom");
        verify(storage, never()).markRescheduled(any(), any(), any());
        verifyNoInteractions(backoffPolicy);
    }

    @Test
    void runtimeExceptionMarksFailedWhenAttemptsExceedMaxRetries() {
        final var job = job(5, 3);
        doThrow(new RuntimeException("boom")).when(jobHandler).handle(TYPE, PARAMS);

        processor.processJob(job);

        verify(storage).markFailed(JOB_ID, "boom");
        verify(storage, never()).markRescheduled(any(), any(), any());
        verifyNoInteractions(backoffPolicy);
    }

    @Test
    void runtimeExceptionWithNullMessageWhenExhaustedUsesAttemptsFallback() {
        final var job = job(3, 3);
        doThrow(new RuntimeException()).when(jobHandler).handle(TYPE, PARAMS);

        processor.processJob(job);

        verify(storage).markFailed(JOB_ID, "job failed after 3 attempts");
    }

    @Test
    void runtimeExceptionWithMessageWhenExhaustedUsesMessageNotAttemptsFallback() {
        final var job = job(3, 3);
        doThrow(new RuntimeException("specific failure")).when(jobHandler).handle(TYPE, PARAMS);

        processor.processJob(job);

        verify(storage).markFailed(JOB_ID, "specific failure");
        verify(storage, never()).markFailed(JOB_ID, "job failed after 3 attempts");
    }

    @Test
    void firstRetryUsesFirstBackoffDelay() {
        final var job = job(0, 3);
        doThrow(new RuntimeException("transient")).when(jobHandler).handle(TYPE, PARAMS);
        final var delay = Duration.ofSeconds(1);
        when(backoffPolicy.delayFor(1)).thenReturn(delay);

        processor.processJob(job);

        verify(storage).markRescheduled(JOB_ID, "transient", delay);
    }

    @Test
    void markFailedStorageFailureFromNonRetryablePathIsSwallowed() {
        final var job = job(1, 3);
        doThrow(new NonRetryableJobException("bad")).when(jobHandler).handle(TYPE, PARAMS);
        doThrow(new RuntimeException("db down")).when(storage).markFailed(JOB_ID, "bad");

        assertDoesNotThrow(() -> processor.processJob(job));
    }

    @Test
    void markFailedStorageFailureWhenRetriesExhaustedIsSwallowed() {
        final var job = job(3, 3);
        doThrow(new RuntimeException("boom")).when(jobHandler).handle(TYPE, PARAMS);
        doThrow(new RuntimeException("db down")).when(storage).markFailed(JOB_ID, "boom");

        assertDoesNotThrow(() -> processor.processJob(job));
    }

    @Test
    void markRescheduledStorageFailureIsSwallowed() {
        final var job = job(1, 3);
        doThrow(new RuntimeException("transient")).when(jobHandler).handle(TYPE, PARAMS);
        when(backoffPolicy.delayFor(2)).thenReturn(Duration.ofSeconds(1));
        doThrow(new RuntimeException("db down"))
                .when(storage)
                .markRescheduled(eq(JOB_ID), any(), any());

        assertDoesNotThrow(() -> processor.processJob(job));
    }
}
