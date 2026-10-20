package uk.co.berdnik.slimjobrunner.store.inmemory;

import static java.util.Objects.requireNonNull;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.spi.StorageException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

public final class InMemoryStorageProvider implements StorageProvider {
    private static final String ERROR_REQUEUED = "job re-queued after processing timeout";
    private static final String ERROR_RETRIES_EXHAUSTED = "job failed after exhausting retries";

    private static final Comparator<InMemoryJob> JOB_COMPARATOR =
            Comparator.comparing(
                            InMemoryJob::scheduledAt,
                            Comparator.nullsLast(Comparator.naturalOrder()))
                    .thenComparing(InMemoryJob::createdAt);

    private final String nodeId;
    private final ConcurrentMap<String, InMemoryJob> jobs;
    private final Clock clock;

    public InMemoryStorageProvider() {
        this(UUID.randomUUID().toString(), new ConcurrentHashMap<>(), Clock.systemUTC());
    }

    public InMemoryStorageProvider(
            final String nodeId, final ConcurrentMap<String, InMemoryJob> jobs, final Clock clock) {
        this.nodeId = requireNonNull(nodeId, "nodeId");
        this.jobs = requireNonNull(jobs, "jobs");
        this.clock = requireNonNull(clock, "clock");
    }

    @Override
    public String newJob(final Duration delay, final JobDetails details, final JobOptions options) {
        final var now = clock.instant();
        final var job =
                new InMemoryJob(
                        UUID.randomUUID().toString(),
                        InMemoryJob.JobState.SCHEDULED,
                        details,
                        options,
                        now,
                        now.plus(delay),
                        now,
                        null,
                        null,
                        0,
                        null);
        jobs.put(job.id(), job);
        return job.id();
    }

    @Override
    public @Nullable Job findById(final String id) {
        return jobs.get(id);
    }

    @Override
    public List<Job> fetchDueAndClaim(final int limit) {
        if (limit <= 0) {
            return List.of();
        }
        final var result = new ArrayList<Job>();
        final var now = clock.instant();
        final var jobsSnapshot = new ArrayList<>(jobs.values());
        jobsSnapshot.sort(JOB_COMPARATOR);
        for (final var job : jobsSnapshot) {
            if (job.state() != InMemoryJob.JobState.SCHEDULED || now.isBefore(dueAt(job))) {
                continue;
            }
            final var claimed = claimed(job, now);
            if (jobs.replace(job.id(), job, claimed)) {
                result.add(claimed);
                if (result.size() == limit) {
                    break;
                }
            }
        }
        return result;
    }

    @Override
    public void release(final String id) {
        final var job = storedJob(id);
        if (job.state() != InMemoryJob.JobState.PROCESSING || !nodeId.equals(job.claimedBy())) {
            throw new StorageException("job is already released or not found: " + id);
        }
        final var now = clock.instant();
        jobs.replace(
                id,
                job,
                new InMemoryJob(
                        job.id(),
                        InMemoryJob.JobState.SCHEDULED,
                        job.details(),
                        job.options(),
                        job.createdAt(),
                        job.scheduledAt(),
                        now,
                        null,
                        null,
                        job.attempts(),
                        null));
    }

    @Override
    public void markSucceeded(final String id) {
        complete(id, InMemoryJob.JobState.SUCCEEDED, null);
    }

    @Override
    public void markFailed(final String id, final String error) {
        complete(id, InMemoryJob.JobState.FAILED, error);
    }

    @Override
    public void markRescheduled(final String id, final String error, final Duration retryDelay) {
        if (retryDelay.isNegative()) {
            throw new IllegalArgumentException("retryDelay must not be negative");
        }
        final var job = storedJob(id);
        if (job.state() != InMemoryJob.JobState.PROCESSING || !nodeId.equals(job.claimedBy())) {
            throw new StorageException("job is already rescheduled or not found: " + id);
        }
        final var now = clock.instant();
        jobs.replace(
                id,
                job,
                new InMemoryJob(
                        job.id(),
                        InMemoryJob.JobState.SCHEDULED,
                        job.details(),
                        job.options(),
                        job.createdAt(),
                        now.plus(retryDelay),
                        now,
                        null,
                        null,
                        job.attempts() + 1,
                        error));
    }

    @Override
    public int requeueOrphanedJobs() {
        int result = 0;
        final var now = clock.instant();
        for (final var job : List.copyOf(jobs.values())) {
            if (!isOrphaned(job, now)) {
                continue;
            }
            final var next =
                    job.attempts() < job.options().maxRetries()
                            ? requeued(job, now)
                            : exhausted(job, now);
            if (jobs.replace(job.id(), job, next)) {
                result++;
            }
        }
        return result;
    }

    private void complete(
            final String id, final InMemoryJob.JobState state, final @Nullable String error) {
        final var job = storedJob(id);
        if (job.state().isTerminal()) {
            throw new StorageException("job is already completed or not found: " + id);
        }
        jobs.replace(
                id,
                job,
                new InMemoryJob(
                        job.id(),
                        state,
                        job.details(),
                        job.options(),
                        job.createdAt(),
                        null,
                        clock.instant(),
                        null,
                        null,
                        job.attempts() + 1,
                        error));
    }

    private InMemoryJob claimed(final InMemoryJob job, final Instant now) {
        return new InMemoryJob(
                job.id(),
                InMemoryJob.JobState.PROCESSING,
                job.details(),
                job.options(),
                job.createdAt(),
                job.scheduledAt(),
                now,
                now.plus(job.options().maxTimeout()),
                nodeId,
                job.attempts(),
                job.lastError());
    }

    private InMemoryJob requeued(final InMemoryJob job, final Instant now) {
        return new InMemoryJob(
                job.id(),
                InMemoryJob.JobState.SCHEDULED,
                job.details(),
                job.options(),
                job.createdAt(),
                now,
                now,
                null,
                null,
                job.attempts() + 1,
                ERROR_REQUEUED);
    }

    private InMemoryJob exhausted(final InMemoryJob job, final Instant now) {
        return new InMemoryJob(
                job.id(),
                InMemoryJob.JobState.FAILED,
                job.details(),
                job.options(),
                job.createdAt(),
                null,
                now,
                null,
                null,
                job.attempts() + 1,
                ERROR_RETRIES_EXHAUSTED);
    }

    private static boolean isOrphaned(final InMemoryJob job, final Instant now) {
        return job.state() == InMemoryJob.JobState.PROCESSING
                && job.claimedUntil() != null
                && !now.isBefore(job.claimedUntil());
    }

    private static Instant dueAt(final InMemoryJob job) {
        return requireNonNull(
                job.scheduledAt(), () -> "scheduled job without scheduled time: " + job.id());
    }

    private InMemoryJob storedJob(final String id) {
        final var job = jobs.get(id);
        if (job == null) {
            throw new StorageException("job not found: " + id);
        }
        return job;
    }
}
