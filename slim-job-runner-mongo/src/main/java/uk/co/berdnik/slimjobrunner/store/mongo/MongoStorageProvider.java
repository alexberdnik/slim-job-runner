package uk.co.berdnik.slimjobrunner.store.mongo;

import static java.util.Objects.requireNonNull;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.COMPLETABLE_FILTER;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.DUE_FILTER;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.EXHAUSTED_ORPHAN_FILTER;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.FAIL_ORPHANED_PIPELINE;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.F_ID;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.IDX_CLAIMED_AT;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.IDX_SCHEDULED_AT;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.RELEASE_PIPELINE;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.REQUEUEABLE_ORPHAN_FILTER;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.REQUEUE_PIPELINE;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.SCHEDULED_AT_SORT;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.SUCCEEDED_PIPELINE;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.byId;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.toJob;
import static uk.co.berdnik.slimjobrunner.store.mongo.Queries.writeDocumentPipeline;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.UpdateOptions;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

/**
 * Mongo storage provider.
 *
 * <p>Schema fields, filters and update pipelines live in {@link Queries}.
 *
 * <p>Field presence by state.
 *
 * <table>
 *   <thead>
 *     <tr>
 *       <th scope="col">Field</th>
 *       <th scope="col">{@code SCHEDULED}</th>
 *       <th scope="col">{@code PROCESSING}</th>
 *       <th scope="col">{@code SUCCEEDED}</th>
 *       <th scope="col">{@code FAILED}</th>
 *     </tr>
 *   </thead>
 *   <tbody>
 *     <tr>
 *       <th scope="row">{@code state}</th>
 *       <td>{@code SCHEDULED}</td>
 *       <td>{@code PROCESSING}</td>
 *       <td>{@code SUCCEEDED}</td>
 *       <td>{@code FAILED}</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">{@code scheduled_at}</th>
 *       <td>present</td>
 *       <td>present <sup>1</sup></td>
 *       <td>absent</td>
 *       <td>absent</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">{@code claimed_at}</th>
 *       <td>absent</td>
 *       <td>present</td>
 *       <td>absent</td>
 *       <td>absent</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">{@code claimed_by}</th>
 *       <td>absent</td>
 *       <td>present</td>
 *       <td>absent</td>
 *       <td>absent</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">{@code last_error}</th>
 *       <td>may be present</td>
 *       <td>absent</td>
 *       <td>absent</td>
 *       <td>present</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">{@code attempts}</th>
 *       <td>{@code >= 0}</td>
 *       <td>{@code >= 0}</td>
 *       <td>{@code >= 1}</td>
 *       <td>{@code >= 1}</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">{@code version}</th>
 *       <td>{@code >= 1}</td>
 *       <td>{@code >= 2}</td>
 *       <td>{@code >= 2}</td>
 *       <td>{@code >= 2}</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">
 *         {@code created_at}, {@code updated_at}, {@code type},
 *         {@code params}, {@code max_retries}, {@code max_timeout_ms}
 *       </th>
 *       <td>always</td>
 *       <td>always</td>
 *       <td>always</td>
 *       <td>always</td>
 *     </tr>
 *   </tbody>
 * </table>
 *
 * <p><sup>1</sup> {@code scheduled_at} is <em>not</em> unset when a job is claimed, so its presence
 * alone does not imply {@code SCHEDULED}. Use {@code claimed_by} to disambiguate.
 *
 * <p>The claim expires at {@code claimed_at + max_timeout_ms}, evaluated against the server clock
 * whenever orphaned jobs are searched for; the deadline itself is not persisted.
 */
public final class MongoStorageProvider implements StorageProvider {
    private static final System.Logger LOGGER =
            System.getLogger(MongoStorageProvider.class.getName());
    private final MongoCollection<Document> jobs;

    private final Bson claimedByMeProcessingFilter;
    private final List<Bson> claimPipeline;

    public MongoStorageProvider(final String nodeId, final MongoCollection<Document> jobs) {
        requireNonNull(nodeId, "nodeId");
        this.jobs = requireNonNull(jobs, "jobs");
        this.claimedByMeProcessingFilter = Queries.claimedByMeProcessingFilter(nodeId);
        this.claimPipeline = Queries.claimPipeline(nodeId);
        jobs.createIndex(IDX_SCHEDULED_AT);
        jobs.createIndex(IDX_CLAIMED_AT);
    }

    @Override
    public String newJob(final Duration delay, final JobDetails details, final JobOptions options) {
        final var id = new ObjectId().toHexString();
        final var fields = Queries.newJobDocument(delay, details, options);
        jobs.updateOne(byId(id), writeDocumentPipeline(fields), new UpdateOptions().upsert(true));
        jobUpdated(new Document(fields).append(F_ID, id));
        return id;
    }

    @Override
    public @Nullable Job findById(final String id) {
        if (!ObjectId.isValid(id)) {
            return null;
        }
        return jobs.find(byId(id)).map(Queries::toJob).first();
    }

    @Override
    public List<Job> fetchDueAndClaim(final int limit) {
        // current implementation does N roundtrips, fine for low load.
        final var result = new ArrayList<Job>();
        for (int i = 0; i < limit; i++) {
            final var job = fetchDueAndClaimOne();
            if (job == null) {
                break;
            }
            result.add(job);
        }
        return result;
    }

    @Override
    public void release(final String id) {
        final var job =
                jobs.findOneAndUpdate(
                        byId(id, claimedByMeProcessingFilter),
                        RELEASE_PIPELINE,
                        new FindOneAndUpdateOptions()
                                .sort(SCHEDULED_AT_SORT)
                                .returnDocument(ReturnDocument.AFTER));
        jobUpdated(requireJob(job, "job is already released or not found: " + id));
    }

    @Override
    public void markSucceeded(final String id) {
        final var job =
                jobs.findOneAndUpdate(
                        byId(id, COMPLETABLE_FILTER),
                        SUCCEEDED_PIPELINE,
                        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
        jobUpdated(requireJob(job, "job is already completed or not found: " + id));
    }

    @Override
    public void markFailed(final String id, final String error) {
        final var job =
                jobs.findOneAndUpdate(
                        byId(id, COMPLETABLE_FILTER),
                        Queries.failedPipeline(error),
                        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
        jobUpdated(requireJob(job, "job is already completed or not found: " + id));
    }

    @Override
    public void markRescheduled(final String id, final String error, final Duration retryDelay) {
        if (retryDelay.isNegative()) {
            throw new IllegalArgumentException("retryDelay must not be negative");
        }
        final var job =
                jobs.findOneAndUpdate(
                        byId(id, claimedByMeProcessingFilter),
                        Queries.reschedulePipeline(error, retryDelay.toMillis()),
                        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
        jobUpdated(requireJob(job, "job is already rescheduled or not found: " + id));
    }

    @Override
    public int requeueOrphanedJobs() {
        final var failedCount = failOrphanedMaxRetries();
        final var requeuedCount = requeueOrphaned();
        return failedCount + requeuedCount;
    }

    private int requeueOrphaned() {
        final var result = jobs.updateMany(REQUEUEABLE_ORPHAN_FILTER, REQUEUE_PIPELINE);
        return (int) result.getModifiedCount();
    }

    private int failOrphanedMaxRetries() {
        final var result = jobs.updateMany(EXHAUSTED_ORPHAN_FILTER, FAIL_ORPHANED_PIPELINE);
        return (int) result.getModifiedCount();
    }

    private @Nullable Job fetchDueAndClaimOne() {
        final var claimed =
                jobs.findOneAndUpdate(
                        DUE_FILTER,
                        claimPipeline,
                        new FindOneAndUpdateOptions()
                                .sort(SCHEDULED_AT_SORT)
                                .returnDocument(ReturnDocument.AFTER));

        if (claimed == null) {
            return null;
        }

        jobUpdated(claimed);
        return toJob(claimed);
    }

    private void jobUpdated(final Document job) {
        LOGGER.log(Level.DEBUG, "jobUpdated: {0}", job.get(F_ID));
        // todo audit; will be implemented later in separate PR
    }

    private static Document requireJob(final @Nullable Document job, final String message) {
        if (job == null) {
            throw new InvalidJobStateException(message);
        }
        return job;
    }
}
