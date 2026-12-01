package uk.co.berdnik.slimjobrunner.core.api;

import java.util.Map;

/**
 * Runs scheduled jobs.
 *
 * <p>Jobs are delivered <em>at least once</em>, so handlers should be idempotent. A job can run
 * more than once when:
 *
 * <ul>
 *   <li>it throws and has retries left (see {@link JobOptions#maxRetries()}); throw {@link
 *       NonRetryableJobException} to fail it without retrying;
 *   <li>the node running it stops or dies before the outcome is stored;
 *   <li>its outcome cannot be stored, e.g. because the storage is unavailable;
 *   <li>it runs longer than {@link JobOptions#maxTimeout()}. The handler is <em>not</em>
 *       interrupted: the job is requeued while the first run carries on, so the two runs can
 *       overlap, on this node or on another one.
 * </ul>
 *
 * <p>The handler is called concurrently, up to {@link JobScheduler.Options#maxConcurrentJobs()} at
 * a time, and must be thread-safe.
 */
public interface JobHandler {
    void handle(String type, Map<String, Object> params) throws NonRetryableJobException;
}
