package uk.co.berdnik.slimjobrunner.storage.jdbc;

import static java.util.Objects.requireNonNull;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.spi.StorageException;

/**
 * Dialect for databases that store timestamps as epoch milliseconds and job ids as integers.
 *
 * <p>Subclasses only supply the database specific SQL fragments: the expression for the current
 * time, the id and timestamp column types, the options appended to the {@code CREATE TABLE}
 * statement, and the row lock clause used when claiming due jobs.
 */
abstract class EpochMillisDialect implements Dialect {
    private static final String ERROR_REQUEUED = "job re-queued after processing timeout";
    private static final String ERROR_RETRIES_EXHAUSTED = "job failed after exhausting retries";

    private final String insertJob;
    private final String claimDueJobs;
    private final String releaseJob;
    private final String succeedJob;
    private final String failJob;
    private final String rescheduleJob;
    private final String requeueOrphaned;
    private final List<String> createSchema;

    EpochMillisDialect(
            final String table,
            final String now,
            final String idColumn,
            final String timestampColumn,
            final String tableOptions,
            final String claimRowLock) {
        requireNonNull(table, "table");
        insertJob =
                """
            INSERT INTO %s (
                version, state, type, params, max_retries,
                max_timeout_ms, created_at, scheduled_at, updated_at, attempts)
            VALUES
                (1, 'SCHEDULED', ?, ?, ?, ?, %s, %s + ?, %s, 0)"""
                        .formatted(table, now, now, now);
        claimDueJobs =
                """
            UPDATE %s
            SET
                state = 'PROCESSING',
                claimed_at = %s,
                claimed_by = ?,
                updated_at = %s,
                version = version + 1
            WHERE id IN (
                SELECT id
                FROM %s
                WHERE state = 'SCHEDULED'
                  AND scheduled_at <= %s
                ORDER BY scheduled_at, created_at LIMIT ?%s)
            RETURNING *"""
                        .formatted(table, now, now, table, now, claimRowLock);
        releaseJob =
                """
            UPDATE %s
            SET
                state = 'SCHEDULED',
                claimed_at = NULL,
                claimed_by = NULL,
                updated_at = %s,
                version = version + 1
            WHERE id = ?
              AND state = 'PROCESSING'
                  AND claimed_by = ?"""
                        .formatted(table, now);
        succeedJob =
                """
            UPDATE %s
            SET
                state = 'SUCCEEDED',
                attempts = attempts + 1,
                scheduled_at = NULL,
                claimed_at = NULL,
                claimed_by = NULL,
                last_error = NULL,
                updated_at = %s,
                version = version + 1
            WHERE id = ?
              AND state IN ('SCHEDULED', 'PROCESSING')"""
                        .formatted(table, now);
        failJob =
                """
            UPDATE %s
            SET
                state = 'FAILED',
                attempts = attempts + 1,
                scheduled_at = NULL,
                claimed_at = NULL,
                claimed_by = NULL,
                last_error = ?,
                updated_at = %s,
                version = version + 1
            WHERE id = ?
                  AND state IN ('SCHEDULED', 'PROCESSING')"""
                        .formatted(table, now);
        rescheduleJob =
                """
            UPDATE %s
            SET
                state = 'SCHEDULED',
                scheduled_at = %s + ?,
                attempts = attempts + 1,
                claimed_at = NULL,
                claimed_by = NULL,
                last_error = ?,
                updated_at = %s,
                version = version + 1
            WHERE id = ?
              AND state = 'PROCESSING'
              AND claimed_by = ?"""
                        .formatted(table, now, now);
        requeueOrphaned =
                """
            UPDATE %s
            SET
                state = CASE WHEN attempts < max_retries THEN 'SCHEDULED' ELSE 'FAILED' END,
                scheduled_at = CASE WHEN attempts < max_retries THEN %s ELSE NULL END,
                last_error = CASE WHEN attempts < max_retries THEN ? ELSE ? END,
                attempts = attempts + 1,
                claimed_at = NULL,
                claimed_by = NULL,
                updated_at = %s,
                version = version + 1
            WHERE state = 'PROCESSING'
              AND claimed_at + max_timeout_ms <= %s"""
                        .formatted(table, now, now, now);
        createSchema =
                List.of(
                        """
                CREATE TABLE IF NOT EXISTS %s (
                    id %s,
                    version INTEGER NOT NULL,
                    state TEXT NOT NULL,
                    type TEXT NOT NULL,
                    params TEXT NOT NULL,
                    max_retries INTEGER NOT NULL,
                    max_timeout_ms INTEGER NOT NULL,
                    created_at %s NOT NULL,
                    scheduled_at %s,
                    updated_at %s NOT NULL,
                    claimed_at %s,
                    claimed_by TEXT,
                    attempts INTEGER NOT NULL,
                    last_error TEXT
                    ) %s"""
                                .formatted(
                                        table,
                                        idColumn,
                                        timestampColumn,
                                        timestampColumn,
                                        timestampColumn,
                                        timestampColumn,
                                        tableOptions),
                        "CREATE INDEX IF NOT EXISTS %s_due ON %s (state, scheduled_at)"
                                .formatted(table, table),
                        "CREATE INDEX IF NOT EXISTS %s_claims ON %s (state, claimed_at)"
                                .formatted(table, table));
    }

    @Override
    public String newJob(
            final Connection connection,
            final Duration delay,
            final JobDetails details,
            final JobOptions options)
            throws SQLException {
        try (var statement =
                connection.prepareStatement(insertJob, Statement.RETURN_GENERATED_KEYS)) {
            statement.setString(1, details.type());
            statement.setString(2, Json.encode(details.params()));
            statement.setInt(3, options.maxRetries());
            statement.setLong(4, options.maxTimeout().toMillis());
            statement.setLong(5, delay.toMillis());
            statement.execute();
            try (var keys = statement.getGeneratedKeys()) {
                keys.next();
                return String.valueOf(keys.getLong(1));
            }
        }
    }

    @Override
    public List<JdbcJob> fetchDueAndClaim(
            final Connection connection, final String nodeId, final int limit) throws SQLException {
        return query(
                connection,
                claimDueJobs,
                statement -> {
                    statement.setString(1, nodeId);
                    statement.setInt(2, limit);
                },
                EpochMillisDialect::toJob);
    }

    @Override
    public void releaseJob(final Connection connection, final String nodeId, final String id)
            throws SQLException {
        final var longId = longId(id);
        try (var statement = connection.prepareStatement(releaseJob)) {
            statement.setLong(1, longId);
            statement.setString(2, nodeId);
            ensureUpdate(statement, id);
        }
    }

    @Override
    public void markSucceeded(final Connection connection, final String id) throws SQLException {
        final var longId = longId(id);
        try (var statement = connection.prepareStatement(succeedJob)) {
            statement.setLong(1, longId);
            ensureUpdate(statement, id);
        }
    }

    @Override
    public void markFailed(final Connection connection, final String id, final String error)
            throws SQLException {
        final var longId = longId(id);
        try (var statement = connection.prepareStatement(failJob)) {
            statement.setString(1, error);
            statement.setLong(2, longId);
            ensureUpdate(statement, id);
        }
    }

    @Override
    public void markRescheduled(
            final Connection connection,
            final String nodeId,
            final String id,
            final String error,
            final Duration retryDelay)
            throws SQLException {
        final var longId = longId(id);
        try (var statement = connection.prepareStatement(rescheduleJob)) {
            statement.setLong(1, retryDelay.toMillis());
            statement.setString(2, error);
            statement.setLong(3, longId);
            statement.setString(4, nodeId);
            ensureUpdate(statement, id);
        }
    }

    @Override
    public int requeueOrphanedJobs(final Connection connection) throws SQLException {
        try (var statement = connection.prepareStatement(requeueOrphaned)) {
            statement.setString(1, ERROR_REQUEUED);
            statement.setString(2, ERROR_RETRIES_EXHAUSTED);
            return statement.executeUpdate();
        }
    }

    @Override
    public void createSchema(final Connection connection) throws SQLException {
        for (final var ddl : createSchema) {
            try (var statement = connection.createStatement()) {
                statement.execute(ddl);
            }
        }
    }

    private static JdbcJob toJob(final ResultSet resultSet) throws SQLException {
        return new JdbcJob(
                String.valueOf(resultSet.getLong("id")),
                resultSet.getInt("version"),
                JdbcJob.State.valueOf(resultSet.getString("state")),
                new JobDetails(resultSet.getString("type"), params(resultSet.getString("params"))),
                new JobOptions(
                        resultSet.getInt("max_retries"),
                        Duration.ofMillis(resultSet.getLong("max_timeout_ms"))),
                Instant.ofEpochMilli(resultSet.getLong("created_at")),
                instant(resultSet, "scheduled_at"),
                Instant.ofEpochMilli(resultSet.getLong("updated_at")),
                instant(resultSet, "claimed_at"),
                resultSet.getString("claimed_by"),
                resultSet.getInt("attempts"),
                resultSet.getString("last_error"));
    }

    private static @Nullable Instant instant(final ResultSet resultSet, final String column)
            throws SQLException {
        final var millis = resultSet.getLong(column);
        return resultSet.wasNull() ? null : Instant.ofEpochMilli(millis);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> params(final String json) {
        final Object decoded;
        try {
            decoded = Json.decode(json);
        } catch (final IllegalArgumentException e) {
            throw new StorageException("invalid json: " + json, e);
        }
        if (!(decoded instanceof Map<?, ?> map)) {
            throw new StorageException("invalid json object: " + json);
        }
        return (Map<String, Object>) map;
    }

    private static void ensureUpdate(final PreparedStatement statement, final String id)
            throws SQLException {
        if (statement.executeUpdate() == 0) {
            throw new StorageException("job is already released or not found: " + id);
        }
    }

    private static <T> List<T> query(
            final Connection connection,
            final String sql,
            final Binder binder,
            final Mapper<T> mapper)
            throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            final var result = new ArrayList<T>();
            try (var resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    result.add(mapper.map(resultSet));
                }
            }
            return result;
        }
    }

    private static long longId(final String id) {
        try {
            return Long.parseLong(id);
        } catch (final NumberFormatException e) {
            throw new StorageException("job not found: " + id);
        }
    }

    @FunctionalInterface
    private interface Mapper<T> {
        T map(ResultSet statement) throws SQLException;
    }

    @FunctionalInterface
    private interface Binder {
        void bind(PreparedStatement statement) throws SQLException;
    }
}
