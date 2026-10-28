package uk.co.berdnik.slimjobrunner.storage.jdbc;

/**
 * PostgreSQL dialect, timestamps are stored as epoch milliseconds in {@code BIGINT} columns.
 *
 * <p>The claim skips rows locked by a concurrent claim: without {@code SKIP LOCKED} every node
 * would claim every due job, because a blocked update only re-checks {@code id IN (...)} and not
 * the state the subquery selected. {@code FOR NO KEY UPDATE} is enough because the claim never
 * changes the id.
 */
public class PostgresDialect extends EpochMillisDialect {

    public PostgresDialect(final String table) {
        super(
                table,
                "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT",
                "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY",
                "BIGINT",
                "",
                "FOR NO KEY UPDATE SKIP LOCKED");
    }
}
