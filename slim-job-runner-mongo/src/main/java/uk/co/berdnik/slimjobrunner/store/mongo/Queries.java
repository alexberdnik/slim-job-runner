package uk.co.berdnik.slimjobrunner.store.mongo;

import static com.mongodb.client.model.Aggregates.set;
import static com.mongodb.client.model.Aggregates.unset;

import com.mongodb.client.model.Field;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Sorts;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;

/**
 * Persisted schema fields, filters and update pipelines used by {@link MongoStorageProvider}.
 *
 * <p>Constant fields hold shared instances and treated as immutable.
 */
final class Queries {

    private enum State {
        SCHEDULED,
        PROCESSING,
        SUCCEEDED,
        FAILED
    }

    static final String F_ID = "_id";
    static final String F_VERSION = "version";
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

    static final Bson IDX_SCHEDULED_AT = Indexes.ascending(F_STATE, F_SCHEDULED_AT);

    /** Orphan cleanup only scans expired claims; a stored deadline keeps that scan bounded. */
    static final Bson IDX_CLAIM_DEADLINE = Indexes.ascending(F_STATE, F_CLAIMED_UNTIL);

    static final Bson COMPLETABLE_FILTER =
            Filters.in(F_STATE, State.PROCESSING.name(), State.SCHEDULED.name());

    static final Bson DUE_FILTER =
            Filters.and(
                    Filters.eq(F_STATE, State.SCHEDULED.name()),
                    expr("$lte", ref(F_SCHEDULED_AT), NOW_REF));

    static final Bson REQUEUEABLE_ORPHAN_FILTER =
            Filters.and(
                    Filters.eq(F_STATE, State.PROCESSING.name()),
                    expr("$lte", ref(F_CLAIMED_UNTIL), NOW_REF),
                    expr("$lt", ref(F_ATTEMPTS), ref(F_MAX_RETRIES)));

    static final Bson EXHAUSTED_ORPHAN_FILTER =
            Filters.and(
                    Filters.eq(F_STATE, State.PROCESSING.name()),
                    expr("$lte", ref(F_CLAIMED_UNTIL), NOW_REF),
                    expr("$gte", ref(F_ATTEMPTS), ref(F_MAX_RETRIES)));

    static final Bson SCHEDULED_AT_SORT = Sorts.ascending(F_SCHEDULED_AT);

    static final Bson CANDIDATE_PROJECTION = Projections.include(F_ID);

    /** {@code PROCESSING -> SCHEDULED} without counting a failed attempt. */
    static final List<Bson> RELEASE_PIPELINE =
            List.of(
                    set(
                            field(F_STATE, State.SCHEDULED.name()),
                            atNow(F_UPDATED_AT),
                            inc(F_VERSION)),
                    unset(F_CLAIMED_AT, F_CLAIMED_UNTIL, F_CLAIMED_BY, F_CLAIM_ID));

    /** Successful completion of an attempt. */
    static final List<Bson> SUCCEEDED_PIPELINE =
            List.of(
                    set(
                            field(F_STATE, State.SUCCEEDED.name()),
                            atNow(F_UPDATED_AT),
                            inc(F_VERSION),
                            inc(F_ATTEMPTS)),
                    unset(
                            F_SCHEDULED_AT,
                            F_CLAIMED_AT,
                            F_CLAIMED_UNTIL,
                            F_CLAIMED_BY,
                            F_CLAIM_ID,
                            F_LAST_ERROR));

    /** Re-queue after a processing timeout: due immediately, one attempt consumed. */
    static final List<Bson> REQUEUE_PIPELINE =
            List.of(
                    set(
                            field(F_STATE, State.SCHEDULED.name()),
                            atNow(F_UPDATED_AT),
                            atNow(F_SCHEDULED_AT),
                            inc(F_VERSION),
                            inc(F_ATTEMPTS),
                            field(F_LAST_ERROR, literal(ERROR_REQUEUED))),
                    unset(F_CLAIMED_AT, F_CLAIMED_UNTIL, F_CLAIMED_BY, F_CLAIM_ID));

    static final List<Bson> FAIL_ORPHANED_PIPELINE = failedPipeline(ERROR_RETRIES_EXHAUSTED);

    private Queries() {}

    static Bson byId(final String id) {
        // ignore invalid objectId
        final var objectId = ObjectId.isValid(id) ? new ObjectId(id) : new ObjectId();
        return Filters.eq(F_ID, objectId);
    }

    /** The job with the given hex id that also matches the given condition. */
    static Bson byId(final String id, final Bson condition) {
        return Filters.and(byId(id), condition);
    }

    /** Jobs claimed by the given node and still {@code PROCESSING}. */
    static Bson claimedByMeProcessingFilter(final String nodeId) {
        return Filters.and(
                Filters.eq(F_STATE, State.PROCESSING.name()), Filters.eq(F_CLAIMED_BY, nodeId));
    }

    /**
     * The candidate jobs of one claim batch that are still due. The state and the due date are
     * re-checked by the server for every document, so a candidate taken by another node in the
     * meantime is skipped rather than taken over.
     */
    static Bson claimCandidatesFilter(final Collection<ObjectId> ids) {
        return Filters.and(Filters.in(F_ID, ids), DUE_FILTER);
    }

    /**
     * The given jobs, if they are still held as {@code PROCESSING} by the given node and claim.
     *
     * <p>The claim id identifies one {@code fetchDueAndClaim} call, so concurrent calls for the
     * same node never read back each other's claims.
     */
    static Bson claimedByClaimFilter(
            final String nodeId, final ObjectId claimId, final Collection<ObjectId> ids) {
        return Filters.and(
                claimedByMeProcessingFilter(nodeId),
                Filters.eq(F_CLAIM_ID, claimId),
                Filters.in(F_ID, ids));
    }

    /**
     * Document of a new job. It carries no {@code _id}: upserts seed that from the filter, and
     * {@code $set} must not touch the immutable field.
     *
     * <p>{@code params} is wrapped in {@link #literal(Object)}: it is opaque data, not a path or an
     * expression, so its keys and values must be stored verbatim.
     */
    static Document newJobDocument(
            final Duration delay, final JobDetails details, final JobOptions options) {
        return new Document(F_VERSION, 1)
                .append(F_STATE, State.SCHEDULED.name())
                .append(F_TYPE, literal(details.type()))
                .append(F_PARAMS, literal(details.params()))
                .append(F_MAX_RETRIES, options.maxRetries())
                .append(F_MAX_TIMEOUT_MS, options.maxTimeout().toMillis())
                .append(F_CREATED_AT, NOW_REF)
                .append(F_SCHEDULED_AT, op("$add", NOW_REF, delay.toMillis()))
                .append(F_UPDATED_AT, NOW_REF)
                .append(F_ATTEMPTS, 0);
    }

    /** Pipeline writing the given document as is, e.g. for an upsert. */
    static List<Bson> writeDocumentPipeline(final Document fields) {
        return List.of(new Document("$set", fields));
    }

    /** Failing a job with the given error. */
    static List<Bson> failedPipeline(final String error) {
        return List.of(
                set(
                        field(F_STATE, State.FAILED.name()),
                        atNow(F_UPDATED_AT),
                        inc(F_VERSION),
                        inc(F_ATTEMPTS),
                        field(F_LAST_ERROR, literal(error))),
                unset(F_SCHEDULED_AT, F_CLAIMED_AT, F_CLAIMED_UNTIL, F_CLAIMED_BY, F_CLAIM_ID));
    }

    /** Re-scheduling a job after a retryable failure. */
    static List<Bson> reschedulePipeline(final String error, final long retryDelayMillis) {
        return List.of(
                set(
                        field(F_STATE, State.SCHEDULED.name()),
                        atNow(F_UPDATED_AT),
                        field(F_SCHEDULED_AT, op("$add", NOW_REF, retryDelayMillis)),
                        inc(F_VERSION),
                        inc(F_ATTEMPTS),
                        field(F_LAST_ERROR, literal(error))),
                unset(F_CLAIMED_AT, F_CLAIMED_UNTIL, F_CLAIMED_BY, F_CLAIM_ID));
    }

    /** Claims a due job for the given node and call, stamping the claim time, deadline and id. */
    static List<Bson> claimPipeline(final String nodeId, final ObjectId claimId) {
        return List.of(
                set(
                        field(F_STATE, State.PROCESSING.name()),
                        atNow(F_UPDATED_AT),
                        atNow(F_CLAIMED_AT),
                        field(F_CLAIMED_UNTIL, op("$add", NOW_REF, ref(F_MAX_TIMEOUT_MS))),
                        field(F_CLAIMED_BY, nodeId),
                        field(F_CLAIM_ID, claimId),
                        inc(F_VERSION)),
                unset(F_LAST_ERROR));
    }

    static MongoJob toJob(final Document document) {
        return new MongoJob(document);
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

    private static Field<Object> atNow(final String name) {
        return field(name, NOW_REF);
    }

    private static Field<Object> inc(final String field) {
        return field(field, op("$add", ref(field), 1));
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
