package uk.co.berdnik.slimjobrunner.spi.inmemory;

import static java.util.Objects.requireNonNull;

import java.time.Clock;
import java.time.Duration;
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
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

public final class InMemoryStorageProvider implements StorageProvider {
    private static final Comparator<InMemoryJob> JOB_COMPARATOR =
            Comparator.comparing(InMemoryJob::scheduledAt).thenComparing(InMemoryJob::createdAt);
    private final String nodeId = UUID.randomUUID().toString();
    private final ConcurrentMap<String, InMemoryJob> jobs;
    private final Clock clock;

    public InMemoryStorageProvider() {
        this(new ConcurrentHashMap<>(), Clock.systemUTC());
    }

    public InMemoryStorageProvider(
            final ConcurrentMap<String, InMemoryJob> jobs, final Clock clock) {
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
    public List<Job> fetchDueAndClaim(final int limit, final Duration claimTimeout) {
        if (limit <= 0) {
            return List.of();
        }
        if (!claimTimeout.isPositive()) {
            throw new IllegalArgumentException("claimTimeout must be positive");
        }
        final var result = new ArrayList<Job>();
        final var now = clock.instant();
        final var jobsSnapshot = new ArrayList<>(jobs.values());
        jobsSnapshot.sort(JOB_COMPARATOR);
        for (final var job : jobsSnapshot) {
            if (job.state() == InMemoryJob.JobState.SCHEDULED && !now.isBefore(job.scheduledAt())) {
                final var claimed =
                        new InMemoryJob(
                                job.id(),
                                InMemoryJob.JobState.PROCESSING,
                                job.details(),
                                job.options(),
                                job.createdAt(),
                                job.scheduledAt(),
                                now,
                                now.plus(claimTimeout),
                                nodeId,
                                job.attempts(),
                                job.lastError());
                if (jobs.replace(job.id(), job, claimed)) {
                    result.add(claimed);
                    if (result.size() == limit) {
                        return result;
                    }
                }
            }
        }
        return result;
    }

    @Override
    public void release(final String id) {
        final var job = requireNonNull(jobs.get(id), "job not found: " + id);
        if (job.state() == InMemoryJob.JobState.PROCESSING && nodeId.equals(job.claimedBy())) {
            releaseInternal(job);
        }
    }

    @Override
    public void markSucceeded(final String id) {
        final var job = requireNonNull(jobs.get(id), "job not found: " + id);
        if (job.state() == InMemoryJob.JobState.PROCESSING && nodeId.equals(job.claimedBy())) {
            jobs.remove(id);
        }
    }

    @Override
    public void markFailed(final String id, final String error) {
        final var job = requireNonNull(jobs.get(id), "job not found: " + id);
        if (job.state() == InMemoryJob.JobState.PROCESSING && nodeId.equals(job.claimedBy())) {
            jobs.remove(id);
        }
    }

    @Override
    public void markRescheduled(final String id, final String error, final Duration retryDelay) {
        if (retryDelay.isNegative()) {
            throw new IllegalArgumentException("retryDelay must be positive or zero");
        }
        final var job = requireNonNull(jobs.get(id), "job not found: " + id);
        if (job.state() == InMemoryJob.JobState.PROCESSING && nodeId.equals(job.claimedBy())) {
            final var now = clock.instant();
            final var released =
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
                            error);
            jobs.replace(job.id(), job, released);
        }
    }

    @Override
    public int requeueOrphanedJobs(final Duration claimTimeout) {
        if (claimTimeout.isNegative()) {
            throw new IllegalArgumentException("claimTimeout must be positive or zero");
        }
        int result = 0;
        final var now = clock.instant();
        for (final var job : jobs.values()) {
            if (job.state() == InMemoryJob.JobState.PROCESSING
                    && job.claimedUntil() != null
                    && !now.isBefore(job.claimedUntil())) {
                releaseInternal(job);
                result++;
            }
        }
        return result;
    }

    private void releaseInternal(final InMemoryJob job) {
        final var released =
                new InMemoryJob(
                        job.id(),
                        InMemoryJob.JobState.SCHEDULED,
                        job.details(),
                        job.options(),
                        job.createdAt(),
                        job.scheduledAt(),
                        clock.instant(),
                        null,
                        null,
                        job.attempts(),
                        null);
        jobs.replace(job.id(), job, released);
    }
}
