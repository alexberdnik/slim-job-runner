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

/**
 * Storage that keeps jobs in memory, for tests and single-process use. Jobs are lost when the
 * process stops. A job is removed as soon as it succeeds or fails.
 *
 * <p>Lock-free: every change is a single atomic operation on the map. Jobs are immutable and every
 * change after a claim counts an attempt or removes the job, so a compare-and-swap against a stale
 * copy always fails.
 */
public final class InMemoryStorageProvider implements StorageProvider {
    private final String nodeId;
    private final ConcurrentMap<String, StoredJob> jobs;
    private final Clock clock;

    public InMemoryStorageProvider() {
        this(UUID.randomUUID().toString(), new ConcurrentHashMap<>(), Clock.systemUTC());
    }

    /** For tests: providers given the same map act as nodes sharing one storage. */
    InMemoryStorageProvider(
            final String nodeId, final ConcurrentMap<String, StoredJob> jobs, final Clock clock) {
        this.nodeId = requireNonNull(nodeId, "nodeId");
        this.jobs = requireNonNull(jobs, "jobs");
        this.clock = requireNonNull(clock, "clock");
    }

    @Override
    public String newJob(final Duration delay, final JobDetails details, final JobOptions options) {
        final var id = UUID.randomUUID().toString();
        jobs.put(
                id,
                new StoredJob(id, details, options, clock.instant().plus(delay), null, null, 0));
        return id;
    }

    @Override
    public List<Job> fetchDueAndClaim(final int limit) {
        final var now = clock.instant();
        final var due =
                jobs.values().stream()
                        .filter(job -> job.claimedBy() == null && !job.scheduledAt().isAfter(now))
                        .sorted(Comparator.comparing(StoredJob::scheduledAt))
                        .toList();
        final var claimed = new ArrayList<Job>();
        for (final var job : due) {
            if (claimed.size() >= limit) {
                break;
            }
            final var claim = job.claim(nodeId, now);
            if (jobs.replace(job.id(), job, claim)) {
                claimed.add(claim);
            }
        }
        return claimed;
    }

    @Override
    public void markSucceeded(final String id) {
        remove(id);
    }

    @Override
    public void markFailed(final String id, final String error) {
        remove(id);
    }

    @Override
    public void markRescheduled(final String id, final String error, final Duration retryDelay) {
        if (retryDelay.isNegative()) {
            throw new IllegalArgumentException("retryDelay must not be negative");
        }
        final var retryAt = clock.instant().plus(retryDelay);
        final var updated =
                jobs.computeIfPresent(
                        id,
                        (key, job) -> {
                            if (!nodeId.equals(job.claimedBy())) {
                                throw notClaimed(id);
                            }
                            return job.retryAt(retryAt);
                        });
        if (updated == null) {
            throw notClaimed(id);
        }
    }

    @Override
    public int requeueOrphanedJobs() {
        final var now = clock.instant();
        int result = 0;
        for (final var job : List.copyOf(jobs.values())) {
            final var claimedUntil = job.claimedUntil();
            if (claimedUntil == null || now.isBefore(claimedUntil)) {
                continue;
            }
            final boolean changed =
                    job.attempts() < job.options().maxRetries()
                            ? jobs.replace(job.id(), job, job.retryAt(now))
                            : jobs.remove(job.id(), job);
            if (changed) {
                result++;
            }
        }
        return result;
    }

    private void remove(final String id) {
        if (jobs.remove(id) == null) {
            throw new StorageException("job is already completed or not found: " + id);
        }
    }

    private static StorageException notClaimed(final String id) {
        return new StorageException("job is not claimed by this node or not found: " + id);
    }

    /** A stored, unfinished job; it is claimed while {@code claimedBy} is set. */
    record StoredJob(
            String id,
            JobDetails details,
            JobOptions options,
            Instant scheduledAt,
            @Nullable String claimedBy,
            @Nullable Instant claimedUntil,
            int attempts)
            implements Job {

        StoredJob claim(final String node, final Instant now) {
            return new StoredJob(
                    id,
                    details,
                    options,
                    scheduledAt,
                    node,
                    now.plus(options.maxTimeout()),
                    attempts);
        }

        /** Unclaims the job and schedules it again, counting the attempt. */
        StoredJob retryAt(final Instant at) {
            return new StoredJob(id, details, options, at, null, null, attempts + 1);
        }
    }
}
