package uk.co.berdnik.slimjobrunner.store.mongo;

import static java.util.Objects.requireNonNull;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Field;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.UpdateOptions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.spi.StorageException;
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
 *       <th scope="row">{@code scheduled_at}</th>
 *       <td>present</td>
 *       <td>present <sup>1</sup></td>
 *       <td>absent</td>
 *       <td>absent</td>
 *     </tr>
 *     <tr>
 *       <th scope="row">
 *         {@code claimed_at}, {@code claimed_until}, {@code claimed_by}, {@code claim_id}
 *       </th>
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
 * <p>The claim deadline is stored in {@code claimed_until}, stamped at claim time as {@code $$NOW +
 * max_timeout_ms} and compared with the server clock whenever orphaned jobs are searched for. The
 * deadline is cleared when the claim ends.
 *
 * <p>Claiming a batch costs three roundtrips: one {@code find} of the oldest due candidates, one
 * {@code updateMany} that claims them, and one {@code find} that reads back the documents this call
 * won. The alternative, a {@code findOneAndUpdate} per job, costs one roundtrip per claimed job.
 *
 * <p>Each claim stamps a fresh {@code claim_id}. The read-back filters on it, so concurrent calls
 * claiming for the same node each read back exactly their own documents, even when they race for
 * the same candidates.
 */
public final class MongoStorageProvider implements StorageProvider {
    private static final String F_ID = "_id";
    private static final String F_VERSION = "version";
    private static final String F_STATE = "state";
    private static final String F_TYPE = "type";
    private static final String F_PARAMS = "params";
    private static final String F_MAX_RETRIES = "max_retries";
    private static final String F_MAX_TIMEOUT_MS = "max_timeout_ms";
    private static final String F_CREATED_AT = "created_at";
    private static final String F_SCHEDULED_AT = "scheduled_at";
    private static final String F_UPDATED_AT = "updated_at";
    private static final String F_CLAIMED_AT = "claimed_at";
    private static final String F_CLAIMED_UNTIL = "claimed_until";
    private static final String F_CLAIMED_BY = "claimed_by";
    private static final String F_CLAIM_ID = "claim_id";
    private static final String F_ATTEMPTS = "attempts";
    private static final String F_LAST_ERROR = "last_error";
    private static final String NOW_REF = "$$NOW";

    private static final String ERROR_REQUEUED = "job re-queued after processing timeout";
    private static final String ERROR_RETRIES_EXHAUSTED = "job failed after exhausting retries";
    private static final ObjectId UNUSED_OBJECT_ID = new ObjectId();

    private final MongoCollection<Document> jobs;
    private final String nodeId;

    public MongoStorageProvider(final String nodeId, final MongoCollection<Document> jobs) {
        this.nodeId = requireNonNull(nodeId, "nodeId");
        this.jobs = requireNonNull(jobs, "jobs");
        jobs.createIndex(Indexes.ascending(F_STATE, F_SCHEDULED_AT));
        jobs.createIndex(Indexes.ascending(F_STATE, F_CLAIMED_UNTIL));
    }

    @Override
    public String newJob(final Duration delay, final JobDetails details, final JobOptions options) {
        final var id = new ObjectId().toHexString();
        final var update =
                List.of(
                        new Document(
                                "$set",
                                new Document(F_VERSION, 1)
                                        .append(F_STATE, State.SCHEDULED.name())
                                        .append(F_TYPE, literal(details.type()))
                                        .append(F_PARAMS, literal(details.params()))
                                        .append(F_MAX_RETRIES, options.maxRetries())
                                        .append(F_MAX_TIMEOUT_MS, options.maxTimeout().toMillis())
                                        .append(F_CREATED_AT, NOW_REF)
                                        .append(
                                                F_SCHEDULED_AT,
                                                op("$add", NOW_REF, delay.toMillis()))
                                        .append(F_UPDATED_AT, NOW_REF)
                                        .append(F_ATTEMPTS, 0)));
        jobs.updateOne(byId(id), update, new UpdateOptions().upsert(true));
        return id;
    }

    @Override
    public List<Job> fetchDueAndClaim(final int limit) {
        if (limit <= 0) {
            return List.of();
        }

        final var candidatesFilter =
                Filters.and(
                        Filters.eq(F_STATE, State.SCHEDULED.name()),
                        expr("$lte", ref(F_SCHEDULED_AT), NOW_REF));
        final var candidates =
                jobs.find(candidatesFilter)
                        .sort(Sorts.ascending(F_SCHEDULED_AT))
                        .limit(limit)
                        .projection(Projections.include(F_ID))
                        .map(it -> it.getObjectId(F_ID))
                        .into(new ArrayList<>());
        if (candidates.isEmpty()) {
            return List.of();
        }

        final var claimId = new ObjectId();
        final Bson claimFilter =
                Filters.and(
                        Filters.in(F_ID, candidates),
                        Filters.eq(F_STATE, State.SCHEDULED.name()),
                        expr("$lte", ref(F_SCHEDULED_AT), NOW_REF));
        final var claimUpdate =
                List.of(
                        Aggregates.set(
                                field(F_STATE, State.PROCESSING.name()),
                                field(F_UPDATED_AT, NOW_REF),
                                field(F_CLAIMED_AT, NOW_REF),
                                field(F_CLAIMED_UNTIL, op("$add", NOW_REF, ref(F_MAX_TIMEOUT_MS))),
                                field(F_CLAIMED_BY, nodeId),
                                field(F_CLAIM_ID, claimId),
                                inc(F_VERSION)),
                        Aggregates.unset(F_LAST_ERROR));
        final var claimed = jobs.updateMany(claimFilter, claimUpdate);
        if (claimed.getModifiedCount() == 0) {
            return List.of();
        }

        final Bson claimedFilter =
                Filters.and(
                        Filters.eq(F_STATE, State.PROCESSING.name()),
                        Filters.eq(F_CLAIMED_BY, nodeId),
                        Filters.eq(F_CLAIM_ID, claimId),
                        Filters.in(F_ID, candidates));
        return jobs.find(claimedFilter)
                .sort(Sorts.ascending(F_SCHEDULED_AT))
                .map(MongoJob::new)
                .into(new ArrayList<>(candidates.size()));
    }

    @Override
    public void release(final String id) {
        final var job =
                jobs.findOneAndUpdate(
                        Filters.and(
                                byId(id),
                                Filters.eq(F_STATE, State.PROCESSING.name()),
                                Filters.eq(F_CLAIMED_BY, nodeId)),
                        List.of(
                                Aggregates.set(
                                        field(F_STATE, State.SCHEDULED.name()),
                                        field(F_UPDATED_AT, NOW_REF),
                                        inc(F_VERSION)),
                                Aggregates.unset(
                                        F_CLAIMED_AT, F_CLAIMED_UNTIL, F_CLAIMED_BY, F_CLAIM_ID)),
                        new FindOneAndUpdateOptions()
                                .sort(Sorts.ascending(F_SCHEDULED_AT))
                                .returnDocument(ReturnDocument.AFTER));
        requireJob(job, "job is already released or not found: " + id);
    }

    @Override
    public void markSucceeded(final String id) {
        final var job =
                jobs.findOneAndUpdate(
                        Filters.and(
                                byId(id),
                                Filters.in(
                                        F_STATE, State.PROCESSING.name(), State.SCHEDULED.name())),
                        List.of(
                                Aggregates.set(
                                        field(F_STATE, State.SUCCEEDED.name()),
                                        field(F_UPDATED_AT, NOW_REF),
                                        inc(F_VERSION),
                                        inc(F_ATTEMPTS)),
                                Aggregates.unset(
                                        F_SCHEDULED_AT,
                                        F_CLAIMED_AT,
                                        F_CLAIMED_UNTIL,
                                        F_CLAIMED_BY,
                                        F_CLAIM_ID,
                                        F_LAST_ERROR)),
                        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
        requireJob(job, "job is already completed or not found: " + id);
    }

    @Override
    public void markFailed(final String id, final String error) {
        final var job =
                jobs.findOneAndUpdate(
                        Filters.and(
                                byId(id),
                                Filters.in(
                                        F_STATE, State.PROCESSING.name(), State.SCHEDULED.name())),
                        List.of(
                                Aggregates.set(
                                        field(F_STATE, State.FAILED.name()),
                                        field(F_UPDATED_AT, NOW_REF),
                                        inc(F_VERSION),
                                        inc(F_ATTEMPTS),
                                        field(F_LAST_ERROR, literal(error))),
                                Aggregates.unset(
                                        F_SCHEDULED_AT,
                                        F_CLAIMED_AT,
                                        F_CLAIMED_UNTIL,
                                        F_CLAIMED_BY,
                                        F_CLAIM_ID)),
                        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
        requireJob(job, "job is already completed or not found: " + id);
    }

    @Override
    public void markRescheduled(final String id, final String error, final Duration retryDelay) {
        if (retryDelay.isNegative()) {
            throw new IllegalArgumentException("retryDelay must not be negative");
        }
        final long retryDelayMillis = retryDelay.toMillis();
        final var job =
                jobs.findOneAndUpdate(
                        Filters.and(
                                byId(id),
                                Filters.eq(F_STATE, State.PROCESSING.name()),
                                Filters.eq(F_CLAIMED_BY, nodeId)),
                        List.of(
                                Aggregates.set(
                                        field(F_STATE, State.SCHEDULED.name()),
                                        field(F_UPDATED_AT, NOW_REF),
                                        field(
                                                F_SCHEDULED_AT,
                                                op("$add", NOW_REF, retryDelayMillis)),
                                        inc(F_VERSION),
                                        inc(F_ATTEMPTS),
                                        field(F_LAST_ERROR, literal(error))),
                                Aggregates.unset(
                                        F_CLAIMED_AT, F_CLAIMED_UNTIL, F_CLAIMED_BY, F_CLAIM_ID)),
                        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
        requireJob(job, "job is already rescheduled or not found: " + id);
    }

    @Override
    public int requeueOrphanedJobs() {
        final var failedCount =
                (int)
                        jobs.updateMany(
                                        Filters.and(
                                                Filters.eq(F_STATE, State.PROCESSING.name()),
                                                expr("$lte", ref(F_CLAIMED_UNTIL), NOW_REF),
                                                expr("$gte", ref(F_ATTEMPTS), ref(F_MAX_RETRIES))),
                                        List.of(
                                                Aggregates.set(
                                                        field(F_STATE, State.FAILED.name()),
                                                        field(F_UPDATED_AT, NOW_REF),
                                                        inc(F_VERSION),
                                                        inc(F_ATTEMPTS),
                                                        field(
                                                                F_LAST_ERROR,
                                                                literal(ERROR_RETRIES_EXHAUSTED))),
                                                Aggregates.unset(
                                                        F_SCHEDULED_AT,
                                                        F_CLAIMED_AT,
                                                        F_CLAIMED_UNTIL,
                                                        F_CLAIMED_BY,
                                                        F_CLAIM_ID)))
                                .getModifiedCount();

        final var requeuedCount =
                (int)
                        jobs.updateMany(
                                        Filters.and(
                                                Filters.eq(F_STATE, State.PROCESSING.name()),
                                                expr("$lte", ref(F_CLAIMED_UNTIL), NOW_REF),
                                                expr("$lt", ref(F_ATTEMPTS), ref(F_MAX_RETRIES))),
                                        List.of(
                                                Aggregates.set(
                                                        field(F_STATE, State.SCHEDULED.name()),
                                                        field(F_UPDATED_AT, NOW_REF),
                                                        field(F_SCHEDULED_AT, NOW_REF),
                                                        inc(F_VERSION),
                                                        inc(F_ATTEMPTS),
                                                        field(
                                                                F_LAST_ERROR,
                                                                literal(ERROR_REQUEUED))),
                                                Aggregates.unset(
                                                        F_CLAIMED_AT,
                                                        F_CLAIMED_UNTIL,
                                                        F_CLAIMED_BY,
                                                        F_CLAIM_ID)))
                                .getModifiedCount();
        return failedCount + requeuedCount;
    }

    private static void requireJob(final @Nullable Document job, final String message) {
        if (job == null) {
            throw new StorageException(message);
        }
    }

    static Bson byId(final String id) {
        // ignore invalid objectId
        final var objectId = ObjectId.isValid(id) ? new ObjectId(id) : UNUSED_OBJECT_ID;
        return Filters.eq(F_ID, objectId);
    }

    /** Field reference usable inside an aggregation expression, e.g. {@code "$attempts"}. */
    private static String ref(final String field) {
        return "$" + field;
    }

    /** Aggregation operator document, e.g. {@code op("$add", "$$NOW", 60_000)}. */
    private static Document op(final String operator, final Object... operands) {
        return new Document(operator, List.of(operands));
    }

    /**
     * {@code $literal}: stops the aggregation stage from interpreting the value. Without it, map
     * keys containing dots are read as field paths and values like {@code "$$NOW"} as expressions.
     */
    private static Document literal(final Object value) {
        return new Document("$literal", value);
    }

    /** {@code $expr}: a condition evaluated by the server, e.g. {@code expr("$lt", f, "$$NOW")}. */
    private static Bson expr(final String operator, final Object... operands) {
        return Filters.expr(op(operator, operands));
    }

    /** A field written by a {@code $set} stage. */
    private static Field<Object> field(final String name, final Object value) {
        return new Field<>(name, value);
    }

    private static Field<Object> inc(final String field) {
        return field(field, op("$add", ref(field), 1));
    }

    public enum State {
        SCHEDULED,
        PROCESSING,
        SUCCEEDED,
        FAILED
    }

    public record MongoJob(String id, JobDetails details, JobOptions options, int attempts)
            implements Job {
        @SuppressWarnings("unchecked")
        MongoJob(final Document doc) {
            this(
                    doc.getObjectId(F_ID).toHexString(),
                    new JobDetails(doc.getString(F_TYPE), doc.get(F_PARAMS, Map.class)),
                    new JobOptions(
                            doc.getInteger(F_MAX_RETRIES),
                            Duration.ofMillis(doc.getLong(F_MAX_TIMEOUT_MS))),
                    doc.getInteger(F_ATTEMPTS));
        }
    }
}
