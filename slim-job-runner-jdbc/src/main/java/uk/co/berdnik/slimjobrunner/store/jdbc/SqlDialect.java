package uk.co.berdnik.slimjobrunner.store.jdbc;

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
 * <p>Runs the given {@link Statements}: binds parameters, executes them and maps the rows. A
 * database whose claim or schema creation does not fit a single statement can extend this class and
 * override {@link #fetchDueAndClaim} or {@link #createSchema}.
 */
class SqlDialect implements Dialect {
    private static final String ERROR_REQUEUED = "job re-queued after processing timeout";
    private static final String ERROR_RETRIES_EXHAUSTED = "job failed after exhausting retries";

    private final Statements sql;

    SqlDialect(final Statements sql) {
        this.sql = sql;
    }

    /**
     * SQL run by {@link SqlDialect}, with the parameters each statement takes, in order.
     *
     * @param createSchema DDL statements, no parameters; must not fail if the schema exists.
     * @param newJob type, params, max retries, max timeout ms, delay ms; generates the id key.
     * @param claimDueJobs node id, limit; returns the claimed rows.
     * @param release id, node id.
     * @param succeed id.
     * @param fail error, id.
     * @param reschedule delay ms, error, id, node id.
     * @param requeueOrphaned requeue error, retries exhausted error.
     */
    record Statements(
            List<String> createSchema,
            String newJob,
            String claimDueJobs,
            String release,
            String succeed,
            String fail,
            String reschedule,
            String requeueOrphaned) {}

    /** PostgreSQL, timestamps as epoch milliseconds in {@code BIGINT} columns. */
    static SqlDialect postgres(final String table) {
        return new SqlDialect(
                standardSql(
                        table,
                        "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT",
                        "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY",
                        "BIGINT",
                        "",
                        " FOR NO KEY UPDATE SKIP LOCKED"));
    }

    /** SQLite, timestamps as epoch milliseconds in {@code INTEGER} columns. */
    static SqlDialect sqlite(final String table) {
        return new SqlDialect(
                standardSql(
                        table,
                        "CAST(unixepoch('now','subsec') * 1000 AS INTEGER)",
                        "INTEGER PRIMARY KEY",
                        "INTEGER",
                        " STRICT",
                        ""));
    }

    /**
     * Statements for databases that support {@code CREATE ... IF NOT EXISTS}, {@code LIMIT} and
     * {@code UPDATE ... RETURNING}.
     *
     * @param now expression for the current time in epoch milliseconds.
     * @param idColumn type and constraints of the generated {@code id} column.
     * @param millisType column type for epoch milliseconds and durations.
     * @param tableOptions appended to {@code CREATE TABLE (...)}.
     * @param lockClause appended to the select of due jobs, e.g. to skip rows locked by others.
     */
    static Statements standardSql(
            final String table,
            final String now,
            final String idColumn,
            final String millisType,
            final String tableOptions,
            final String lockClause) {
        final var unclaim =
                """
                    claimed_at = NULL,
                    claimed_until = NULL,
                    claimed_by = NULL,
                    updated_at = %s,
                    version = version + 1\
                """
                        .formatted(now);
        return new Statements(
                List.of(
                        """
                        CREATE TABLE IF NOT EXISTS %1$s (
                            id %2$s,
                            version INTEGER NOT NULL,
                            state TEXT NOT NULL,
                            type TEXT NOT NULL,
                            params TEXT NOT NULL,
                            max_retries INTEGER NOT NULL,
                            max_timeout_ms %3$s NOT NULL,
                            created_at %3$s NOT NULL,
                            scheduled_at %3$s,
                            updated_at %3$s NOT NULL,
                            claimed_at %3$s,
                            claimed_until %3$s,
                            claimed_by TEXT,
                            attempts INTEGER NOT NULL,
                            last_error TEXT
                        )%4$s\
                        """
                                .formatted(table, idColumn, millisType, tableOptions),
                        "CREATE INDEX IF NOT EXISTS %1$s_due ON %1$s (state, scheduled_at)"
                                .formatted(table),
                        "CREATE INDEX IF NOT EXISTS %1$s_claims ON %1$s (state, claimed_until)"
                                .formatted(table)),
                """
                INSERT INTO %1$s (
                    version, state, type, params, max_retries,
                    max_timeout_ms, created_at, scheduled_at, updated_at, attempts)
                VALUES
                    (1, 'SCHEDULED', ?, ?, ?, ?, %2$s, %2$s + ?, %2$s, 0)\
                """
                        .formatted(table, now),
                """
                UPDATE %1$s
                SET
                    state = 'PROCESSING',
                    claimed_at = %2$s,
                    claimed_until = %2$s + max_timeout_ms,
                    claimed_by = ?,
                    updated_at = %2$s,
                    version = version + 1
                WHERE id IN (
                    SELECT id
                    FROM %1$s
                    WHERE state = 'SCHEDULED'
                      AND scheduled_at <= %2$s
                    ORDER BY scheduled_at, created_at LIMIT ?%3$s)
                RETURNING *\
                """
                        .formatted(table, now, lockClause),
                """
                UPDATE %1$s
                SET
                    state = 'SCHEDULED',
                %2$s
                WHERE id = ?
                  AND state = 'PROCESSING'
                  AND claimed_by = ?\
                """
                        .formatted(table, unclaim),
                """
                UPDATE %1$s
                SET
                    state = 'SUCCEEDED',
                    attempts = attempts + 1,
                    scheduled_at = NULL,
                    last_error = NULL,
                %2$s
                WHERE id = ?
                  AND state IN ('SCHEDULED', 'PROCESSING')\
                """
                        .formatted(table, unclaim),
                """
                UPDATE %1$s
                SET
                    state = 'FAILED',
                    attempts = attempts + 1,
                    scheduled_at = NULL,
                    last_error = ?,
                %2$s
                WHERE id = ?
                  AND state IN ('SCHEDULED', 'PROCESSING')\
                """
                        .formatted(table, unclaim),
                """
                UPDATE %1$s
                SET
                    state = 'SCHEDULED',
                    scheduled_at = %2$s + ?,
                    attempts = attempts + 1,
                    last_error = ?,
                %3$s
                WHERE id = ?
                  AND state = 'PROCESSING'
                  AND claimed_by = ?\
                """
                        .formatted(table, now, unclaim),
                """
                UPDATE %1$s
                SET
                    state = CASE WHEN attempts < max_retries THEN 'SCHEDULED' ELSE 'FAILED' END,
                    scheduled_at = CASE WHEN attempts < max_retries THEN %2$s ELSE NULL END,
                    last_error = CASE WHEN attempts < max_retries THEN ? ELSE ? END,
                    attempts = attempts + 1,
                %3$s
                WHERE state = 'PROCESSING'
                  AND claimed_until <= %2$s\
                """
                        .formatted(table, now, unclaim));
    }

    @Override
    public String newJob(
            final Connection connection,
            final Duration delay,
            final JobDetails details,
            final JobOptions options)
            throws SQLException {
        try (var statement =
                connection.prepareStatement(sql.newJob(), Statement.RETURN_GENERATED_KEYS)) {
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
        try (var statement = connection.prepareStatement(sql.claimDueJobs())) {
            statement.setString(1, nodeId);
            statement.setInt(2, limit);
            final var jobs = new ArrayList<JdbcJob>();
            try (var resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    jobs.add(toJob(resultSet));
                }
            }
            return jobs;
        }
    }

    @Override
    public void releaseJob(final Connection connection, final String nodeId, final String id)
            throws SQLException {
        final var longId = longId(id);
        try (var statement = connection.prepareStatement(sql.release())) {
            statement.setLong(1, longId);
            statement.setString(2, nodeId);
            ensureUpdate(statement, id);
        }
    }

    @Override
    public void markSucceeded(final Connection connection, final String id) throws SQLException {
        final var longId = longId(id);
        try (var statement = connection.prepareStatement(sql.succeed())) {
            statement.setLong(1, longId);
            ensureUpdate(statement, id);
        }
    }

    @Override
    public void markFailed(final Connection connection, final String id, final String error)
            throws SQLException {
        final var longId = longId(id);
        try (var statement = connection.prepareStatement(sql.fail())) {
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
        try (var statement = connection.prepareStatement(sql.reschedule())) {
            statement.setLong(1, retryDelay.toMillis());
            statement.setString(2, error);
            statement.setLong(3, longId);
            statement.setString(4, nodeId);
            ensureUpdate(statement, id);
        }
    }

    @Override
    public int requeueOrphanedJobs(final Connection connection) throws SQLException {
        try (var statement = connection.prepareStatement(sql.requeueOrphaned())) {
            statement.setString(1, ERROR_REQUEUED);
            statement.setString(2, ERROR_RETRIES_EXHAUSTED);
            return statement.executeUpdate();
        }
    }

    @Override
    public void createSchema(final Connection connection) throws SQLException {
        for (final var ddl : sql.createSchema()) {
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
                instant(resultSet, "claimed_until"),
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
            throw new StorageException("job is already processed or not found: " + id);
        }
    }

    private static long longId(final String id) {
        try {
            return Long.parseLong(id);
        } catch (final NumberFormatException e) {
            throw new StorageException("job not found: " + id);
        }
    }
}
