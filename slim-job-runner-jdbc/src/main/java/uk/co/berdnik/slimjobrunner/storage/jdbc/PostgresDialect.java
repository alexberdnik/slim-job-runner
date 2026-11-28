package uk.co.berdnik.slimjobrunner.storage.jdbc;

import java.util.List;

/**
 * PostgreSQL dialect, timestamps are stored as epoch milliseconds in {@code BIGINT} columns.
 *
 * <p>The claim skips rows locked by a concurrent claim: without {@code SKIP LOCKED} every node
 * would claim every due job, because a blocked update only re-checks {@code id IN (...)} and not
 * the state the subquery selected. {@code FOR NO KEY UPDATE} is enough because the claim never
 * changes the id.
 */
public class PostgresDialect extends EpochMillisDialect {
    private static final String CREATE_TABLE =
            """
            CREATE TABLE IF NOT EXISTS %s (
                id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                version INTEGER NOT NULL,
                state TEXT NOT NULL,
                type TEXT NOT NULL,
                params TEXT NOT NULL,
                max_retries INTEGER NOT NULL,
                max_timeout_ms INTEGER NOT NULL,
                created_at BIGINT NOT NULL,
                scheduled_at BIGINT,
                updated_at BIGINT NOT NULL,
                claimed_at BIGINT,
                claimed_by TEXT,
                attempts INTEGER NOT NULL,
                last_error TEXT
            )\
            """;

    public PostgresDialect(final String table) {
        super(
                table,
                "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT",
                List.of(
                        CREATE_TABLE.formatted(table),
                        "CREATE INDEX IF NOT EXISTS %1$s_due ON %1$s (state, scheduled_at)"
                                .formatted(table),
                        "CREATE INDEX IF NOT EXISTS %1$s_claims ON %1$s (state, claimed_at)"
                                .formatted(table)),
                "FOR NO KEY UPDATE SKIP LOCKED");
    }
}
