package uk.co.berdnik.slimjobrunner.storage.jdbc;

import java.util.List;

/** PostgreSQL dialect, timestamps are stored as epoch milliseconds in {@code BIGINT} columns. */
public class PostgresDialect extends EpochMillisDialect {
    private static final String NOW = "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT";

    private final List<String> sqlCreateSchema;
    private final String sqlNewJob;
    private final String sqlClaimDueJobs;
    private final String sqlReleaseJob;
    private final String sqlSucceedJob;
    private final String sqlFailJob;
    private final String sqlRescheduleJob;
    private final String sqlRequeueOrphaned;

    public PostgresDialect(final String table) {
        this.sqlCreateSchema =
                List.of(
                        """
                        CREATE TABLE IF NOT EXISTS %s (
                            id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                            version INTEGER NOT NULL,
                            state TEXT NOT NULL,
                            type TEXT NOT NULL,
                            params TEXT NOT NULL,
                            max_retries INTEGER NOT NULL,
                            max_timeout_ms BIGINT NOT NULL,
                            created_at BIGINT NOT NULL,
                            scheduled_at BIGINT,
                            updated_at BIGINT NOT NULL,
                            claimed_at BIGINT,
                            claimed_until BIGINT,
                            claimed_by TEXT,
                            attempts INTEGER NOT NULL,
                            last_error TEXT
                        )\
                        """
                                .formatted(table),
                        "CREATE INDEX IF NOT EXISTS %1$s_due ON %1$s (state, scheduled_at)"
                                .formatted(table),
                        "CREATE INDEX IF NOT EXISTS %1$s_claims ON %1$s (state, claimed_until)"
                                .formatted(table));
        this.sqlNewJob =
                """
                INSERT INTO %s (
                    version, state, type, params, max_retries,
                    max_timeout_ms, created_at, scheduled_at, updated_at, attempts)
                VALUES
                    (1, 'SCHEDULED', ?, ?, ?, ?, %s, %s + ?, %s, 0)\
                """
                        .formatted(table, NOW, NOW, NOW);
        this.sqlClaimDueJobs =
                """
                UPDATE %s
                SET
                    state = 'PROCESSING',
                    claimed_at = %s,
                    claimed_until = %s + max_timeout_ms,
                    claimed_by = ?,
                    updated_at = %s,
                    version = version + 1
                WHERE id IN (
                    SELECT id
                    FROM %s
                    WHERE state = 'SCHEDULED'
                      AND scheduled_at <= %s
                    ORDER BY scheduled_at, created_at LIMIT ? FOR NO KEY UPDATE SKIP LOCKED)
                RETURNING *\
                """
                        .formatted(table, NOW, NOW, NOW, table, NOW);
        this.sqlReleaseJob =
                """
                UPDATE %s
                SET
                    state = 'SCHEDULED',
                    claimed_at = NULL,
                    claimed_until = NULL,
                    claimed_by = NULL,
                    updated_at = %s,
                    version = version + 1
                WHERE id = ?
                  AND state = 'PROCESSING'
                      AND claimed_by = ?\
                """
                        .formatted(table, NOW);
        this.sqlSucceedJob =
                """
                UPDATE %s
                SET
                    state = 'SUCCEEDED',
                    attempts = attempts + 1,
                    scheduled_at = NULL,
                    claimed_at = NULL,
                    claimed_until = NULL,
                    claimed_by = NULL,
                    last_error = NULL,
                    updated_at = %s,
                    version = version + 1
                WHERE id = ?
                  AND state IN ('SCHEDULED', 'PROCESSING')\
                """
                        .formatted(table, NOW);
        this.sqlFailJob =
                """
                UPDATE %s
                SET
                    state = 'FAILED',
                    attempts = attempts + 1,
                    scheduled_at = NULL,
                    claimed_at = NULL,
                    claimed_until = NULL,
                    claimed_by = NULL,
                    last_error = ?,
                    updated_at = %s,
                    version = version + 1
                WHERE id = ?
                      AND state IN ('SCHEDULED', 'PROCESSING')\
                """
                        .formatted(table, NOW);
        this.sqlRescheduleJob =
                """
                UPDATE %s
                SET
                    state = 'SCHEDULED',
                    scheduled_at = %s + ?,
                    attempts = attempts + 1,
                    claimed_at = NULL,
                    claimed_until = NULL,
                    claimed_by = NULL,
                    last_error = ?,
                    updated_at = %s,
                    version = version + 1
                WHERE id = ?
                  AND state = 'PROCESSING'
                  AND claimed_by = ?\
                """
                        .formatted(table, NOW, NOW);
        this.sqlRequeueOrphaned =
                """
                UPDATE %s
                SET
                    state = CASE WHEN attempts < max_retries THEN 'SCHEDULED' ELSE 'FAILED' END,
                    scheduled_at = CASE WHEN attempts < max_retries THEN %s ELSE NULL END,
                    last_error = CASE WHEN attempts < max_retries THEN ? ELSE ? END,
                    attempts = attempts + 1,
                    claimed_at = NULL,
                    claimed_until = NULL,
                    claimed_by = NULL,
                    updated_at = %s,
                    version = version + 1
                WHERE state = 'PROCESSING'
                  AND claimed_until <= %s\
                """
                        .formatted(table, NOW, NOW, NOW);
    }

    @Override
    List<String> sqlCreateSchema() {
        return sqlCreateSchema;
    }

    @Override
    String sqlNewJob() {
        return sqlNewJob;
    }

    @Override
    String sqlClaimDueJobs() {
        return sqlClaimDueJobs;
    }

    @Override
    String sqlReleaseJob() {
        return sqlReleaseJob;
    }

    @Override
    String sqlSucceedJob() {
        return sqlSucceedJob;
    }

    @Override
    String sqlFailJob() {
        return sqlFailJob;
    }

    @Override
    String sqlRescheduleJob() {
        return sqlRescheduleJob;
    }

    @Override
    String sqlRequeueOrphaned() {
        return sqlRequeueOrphaned;
    }
}
