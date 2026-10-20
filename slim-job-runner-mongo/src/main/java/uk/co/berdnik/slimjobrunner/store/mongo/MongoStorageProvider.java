package uk.co.berdnik.slimjobrunner.store.mongo;

import static java.util.Objects.requireNonNull;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.UpdateOptions;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

/**
 * Mongo storage provider.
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
 *       <th scope="row">{@code scheduledAt}</th>
 *       <td>present</td>
 *       <td>present <sup>1</sup></td>
 *       <td>absent</td>
 *       <td>absent</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">{@code claimedUntil}</th>
 *       <td>absent</td>
 *       <td>present</td>
 *       <td>absent</td>
 *       <td>absent</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">{@code claimedBy}</th>
 *       <td>absent</td>
 *       <td>present</td>
 *       <td>absent</td>
 *       <td>absent</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">{@code lastError}</th>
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
 *         {@code createdAt}, {@code updatedAt}, {@code type},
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
 * <p><sup>1</sup> {@code scheduledAt} is <em>not</em> unset when a job is claimed, so its presence
 * alone does not imply {@code SCHEDULED}. Use {@code claimedBy} to disambiguate.
 */
public final class MongoStorageProvider implements StorageProvider {
    private static final System.Logger LOGGER =
            System.getLogger(MongoStorageProvider.class.getName());

    private static final String FIELD_ID = "_id";
    private static final String FIELD_VERSION = "version";
    public static final String FIELD_VERSION_REF = "$" + FIELD_VERSION;
    private static final String FIELD_STATE = "state";
    private static final String FIELD_DETAILS_TYPE = "type";
    private static final String FIELD_DETAILS_PARAMS = "params";
    private static final String FIELD_OPTIONS_MAX_RETRIES = "max_retries";
    private static final String FIELD_OPTIONS_MAX_RETRIES_REF = "$" + FIELD_OPTIONS_MAX_RETRIES;
    private static final String FIELD_OPTIONS_MAX_TIMEOUT_MS = "max_timeout_ms";
    public static final String FIELD_OPTIONS_MAX_TIMEOUT_REF = "$" + FIELD_OPTIONS_MAX_TIMEOUT_MS;
    private static final String FIELD_CREATED_AT = "createdAt";
    private static final String FIELD_SCHEDULED_AT = "scheduledAt";
    public static final String FIELD_SCHEDULED_AT_REF = "$" + FIELD_SCHEDULED_AT;
    private static final String FIELD_UPDATED_AT = "updatedAt";
    private static final String FIELD_CLAIMED_UNTIL = "claimedUntil";
    private static final String FIELD_CLAIMED_BY = "claimedBy";
    private static final String FIELD_ATTEMPTS = "attempts";
    private static final String FIELD_ATTEMPTS_REF = "$" + FIELD_ATTEMPTS;
    private static final String FIELD_LAST_ERROR = "lastError";

    private static final String NOW_REF = "$$NOW";

    private final String nodeId;
    private final MongoCollection<Document> jobs;

    public MongoStorageProvider(final String nodeId, final MongoCollection<Document> jobs) {
        this.nodeId = requireNonNull(nodeId, "nodeId");
        this.jobs = requireNonNull(jobs, "jobs");
        jobs.createIndex(Indexes.ascending(FIELD_STATE, FIELD_SCHEDULED_AT));
        jobs.createIndex(Indexes.ascending(FIELD_STATE, FIELD_CLAIMED_UNTIL));
    }

    @Override
    public String newJob(final Duration delay, final JobDetails details, final JobOptions options) {
        final var id = new ObjectId();
        final var job =
                new Document(FIELD_VERSION, 1)
                        .append(FIELD_STATE, State.SCHEDULED.name())
                        .append(FIELD_DETAILS_TYPE, details.type())
                        .append(FIELD_DETAILS_PARAMS, details.params())
                        .append(FIELD_OPTIONS_MAX_RETRIES, options.maxRetries())
                        .append(FIELD_OPTIONS_MAX_TIMEOUT_MS, options.maxTimeout().toMillis())
                        .append(FIELD_CREATED_AT, NOW_REF)
                        .append(
                                FIELD_SCHEDULED_AT,
                                new Document("$add", List.of(NOW_REF, delay.toMillis())))
                        .append(FIELD_UPDATED_AT, NOW_REF)
                        .append(FIELD_ATTEMPTS, 0);
        final var fields = new Document(job);
        jobs.updateOne(
                Filters.eq(FIELD_ID, id),
                List.of(new Document("$set", fields)),
                new UpdateOptions().upsert(true));
        job.append(FIELD_ID, id);
        jobUpdated(job);
        return id.toHexString();
    }

    @Override
    public @Nullable Job findById(final String id) {
        if (!ObjectId.isValid(id)) {
            return null;
        }
        return jobs.find(Filters.eq(FIELD_ID, id)).map(MongoStorageProvider::toJob).first();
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
                        Filters.and(
                                Filters.eq(FIELD_ID, id),
                                Filters.eq(FIELD_STATE, State.PROCESSING.name()),
                                Filters.eq(FIELD_CLAIMED_BY, nodeId)),
                        List.of(
                                new Document(
                                        "$set",
                                        new Document()
                                                .append(FIELD_STATE, State.SCHEDULED.name())
                                                .append(FIELD_UPDATED_AT, NOW_REF)
                                                .append(
                                                        FIELD_VERSION,
                                                        new Document(
                                                                "$add",
                                                                List.of(FIELD_VERSION_REF, 1)))),
                                new Document(
                                        "$unset", List.of(FIELD_CLAIMED_UNTIL, FIELD_CLAIMED_BY))),
                        new FindOneAndUpdateOptions()
                                .sort(Sorts.ascending(FIELD_SCHEDULED_AT))
                                .returnDocument(ReturnDocument.AFTER));
        jobUpdated(requireJob(job, "job is already released or not found: " + id));
    }

    @Override
    public void markSucceeded(final String id) {
        final var job =
                jobs.findOneAndUpdate(
                        Filters.and(
                                Filters.eq(FIELD_ID, id),
                                Filters.in(
                                        FIELD_STATE,
                                        State.PROCESSING.name(),
                                        State.SCHEDULED.name())),
                        List.of(
                                new Document(
                                        "$set",
                                        new Document()
                                                .append(FIELD_STATE, State.SUCCEEDED.name())
                                                .append(FIELD_UPDATED_AT, NOW_REF)
                                                .append(
                                                        FIELD_VERSION,
                                                        new Document(
                                                                "$add",
                                                                List.of(FIELD_VERSION_REF, 1)))
                                                .append(
                                                        FIELD_ATTEMPTS,
                                                        new Document(
                                                                "$add",
                                                                List.of(FIELD_ATTEMPTS_REF, 1)))),
                                new Document(
                                        "$unset",
                                        List.of(
                                                FIELD_SCHEDULED_AT,
                                                FIELD_CLAIMED_UNTIL,
                                                FIELD_CLAIMED_BY,
                                                FIELD_LAST_ERROR))),
                        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
        jobUpdated(requireJob(job, "job is already completed or not found: " + id));
    }

    @Override
    public void markFailed(final String id, final String error) {
        final var job =
                jobs.findOneAndUpdate(
                        Filters.and(
                                Filters.eq(FIELD_ID, id),
                                Filters.in(
                                        FIELD_STATE,
                                        State.PROCESSING.name(),
                                        State.SCHEDULED.name())),
                        List.of(
                                new Document(
                                        "$set",
                                        new Document()
                                                .append(FIELD_STATE, State.FAILED.name())
                                                .append(FIELD_UPDATED_AT, NOW_REF)
                                                .append(
                                                        FIELD_VERSION,
                                                        new Document(
                                                                "$add",
                                                                List.of(FIELD_VERSION_REF, 1)))
                                                .append(
                                                        FIELD_ATTEMPTS,
                                                        new Document(
                                                                "$add",
                                                                List.of(FIELD_ATTEMPTS_REF, 1)))
                                                .append(FIELD_LAST_ERROR, error)),
                                new Document(
                                        "$unset",
                                        List.of(
                                                FIELD_SCHEDULED_AT,
                                                FIELD_CLAIMED_UNTIL,
                                                FIELD_CLAIMED_BY))),
                        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
        jobUpdated(requireJob(job, "job is already completed or not found: " + id));
    }

    @Override
    public void markRescheduled(final String id, final String error, final Duration retryDelay) {
        final var job =
                jobs.findOneAndUpdate(
                        Filters.and(
                                Filters.eq(FIELD_ID, id),
                                Filters.eq(FIELD_STATE, State.PROCESSING.name()),
                                Filters.eq(FIELD_CLAIMED_BY, nodeId)),
                        List.of(
                                new Document(
                                        "$set",
                                        new Document()
                                                .append(FIELD_STATE, State.SCHEDULED.name())
                                                .append(FIELD_UPDATED_AT, NOW_REF)
                                                .append(
                                                        FIELD_SCHEDULED_AT,
                                                        new Document(
                                                                "$add",
                                                                List.of(
                                                                        NOW_REF,
                                                                        retryDelay.toMillis())))
                                                .append(
                                                        FIELD_VERSION,
                                                        new Document(
                                                                "$add",
                                                                List.of(FIELD_VERSION_REF, 1)))
                                                .append(
                                                        FIELD_ATTEMPTS,
                                                        new Document(
                                                                "$add",
                                                                List.of(FIELD_ATTEMPTS_REF, 1)))
                                                .append(FIELD_LAST_ERROR, error)),
                                new Document(
                                        "$unset", List.of(FIELD_CLAIMED_UNTIL, FIELD_CLAIMED_BY))),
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
        final var pipeline =
                List.of(
                        new Document(
                                "$set",
                                new Document()
                                        .append(FIELD_STATE, State.SCHEDULED.name())
                                        .append(FIELD_UPDATED_AT, NOW_REF)
                                        .append(FIELD_SCHEDULED_AT, NOW_REF)
                                        .append(
                                                FIELD_VERSION,
                                                new Document("$add", List.of(FIELD_VERSION_REF, 1)))
                                        .append(
                                                FIELD_ATTEMPTS,
                                                new Document(
                                                        "$add", List.of(FIELD_ATTEMPTS_REF, 1)))
                                        .append(
                                                FIELD_LAST_ERROR,
                                                "job re-queued after processing timeout")),
                        new Document("$unset", List.of(FIELD_CLAIMED_UNTIL, FIELD_CLAIMED_BY)));

        final var result =
                jobs.updateMany(
                        Filters.and(
                                Filters.eq(FIELD_STATE, State.PROCESSING.name()),
                                Filters.expr(
                                        new Document("$lt", List.of(FIELD_CLAIMED_UNTIL, NOW_REF))),
                                Filters.expr(
                                        new Document(
                                                "$lt",
                                                List.of(
                                                        FIELD_ATTEMPTS_REF,
                                                        FIELD_OPTIONS_MAX_RETRIES_REF)))),
                        pipeline);

        return (int) result.getModifiedCount();
    }

    private int failOrphanedMaxRetries() {
        final var pipeline =
                List.of(
                        new Document(
                                "$set",
                                new Document()
                                        .append(FIELD_STATE, State.FAILED.name())
                                        .append(FIELD_UPDATED_AT, NOW_REF)
                                        .append(
                                                FIELD_VERSION,
                                                new Document("$add", List.of(FIELD_VERSION_REF, 1)))
                                        .append(
                                                FIELD_ATTEMPTS,
                                                new Document(
                                                        "$add", List.of(FIELD_ATTEMPTS_REF, 1)))
                                        .append(
                                                FIELD_LAST_ERROR,
                                                "job failed after exhausting retries")),
                        new Document(
                                "$unset",
                                List.of(
                                        FIELD_SCHEDULED_AT,
                                        FIELD_CLAIMED_UNTIL,
                                        FIELD_CLAIMED_BY)));

        final var result =
                jobs.updateMany(
                        Filters.and(
                                Filters.eq(FIELD_STATE, State.PROCESSING.name()),
                                Filters.expr(
                                        new Document("$lt", List.of(FIELD_CLAIMED_UNTIL, NOW_REF))),
                                Filters.expr(
                                        new Document(
                                                "$gte",
                                                List.of(
                                                        FIELD_ATTEMPTS_REF,
                                                        FIELD_OPTIONS_MAX_RETRIES_REF)))),
                        pipeline);

        return (int) result.getModifiedCount();
    }

    private @Nullable Job fetchDueAndClaimOne() {
        final var claimUpdate =
                new Document(
                        "$set",
                        new Document()
                                .append(FIELD_STATE, State.PROCESSING.name())
                                .append(FIELD_UPDATED_AT, NOW_REF)
                                .append(
                                        FIELD_CLAIMED_UNTIL,
                                        new Document(
                                                "$add",
                                                List.of(NOW_REF, FIELD_OPTIONS_MAX_TIMEOUT_REF)))
                                .append(FIELD_CLAIMED_BY, nodeId)
                                .append(
                                        FIELD_VERSION,
                                        new Document("$add", List.of(FIELD_VERSION_REF, 1))));

        final var pipeline = List.of(claimUpdate, new Document("$unset", FIELD_LAST_ERROR));

        final var claimed =
                jobs.findOneAndUpdate(
                        Filters.and(
                                Filters.eq(FIELD_STATE, State.SCHEDULED.name()),
                                Filters.expr(
                                        new Document(
                                                "$lte", List.of(FIELD_SCHEDULED_AT_REF, NOW_REF)))),
                        pipeline,
                        new FindOneAndUpdateOptions()
                                .sort(Sorts.ascending(FIELD_SCHEDULED_AT))
                                .returnDocument(ReturnDocument.AFTER));

        if (claimed == null) {
            return null;
        }

        jobUpdated(claimed);
        return toJob(claimed);
    }

    private void jobUpdated(final Document job) {
        LOGGER.log(Level.DEBUG, "jobUpdated: {0}", job.get(FIELD_ID));
        // todo audit; will be implemented later in separate PR
    }

    private static Document requireJob(final @Nullable Document job, final String message) {
        if (job == null) {
            throw new InvalidJobStateException(message);
        }
        return job;
    }

    private static MongoJob toJob(final Document document) {
        return new MongoJob(document);
    }

    private enum State {
        SCHEDULED,
        PROCESSING,
        SUCCEEDED,
        FAILED
    }

    public record MongoJob(String id, JobDetails details, JobOptions options, int attempts)
            implements Job {
        @SuppressWarnings("unchecked")
        public MongoJob(final Document doc) {
            this(
                    doc.getObjectId(FIELD_ID).toHexString(),
                    new JobDetails(
                            doc.getString(FIELD_DETAILS_TYPE),
                            doc.get(FIELD_DETAILS_PARAMS, Map.class)),
                    new JobOptions(
                            doc.getInteger(FIELD_OPTIONS_MAX_RETRIES),
                            Duration.ofMillis(doc.getLong(FIELD_OPTIONS_MAX_TIMEOUT_MS))),
                    doc.getInteger(FIELD_ATTEMPTS));
        }
    }
}
