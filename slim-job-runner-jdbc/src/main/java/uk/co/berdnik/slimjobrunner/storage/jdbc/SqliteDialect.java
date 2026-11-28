package uk.co.berdnik.slimjobrunner.storage.jdbc;

import java.util.List;

/**
 * SQLite dialect, timestamps are stored as epoch milliseconds in {@code INTEGER} columns.
 *
 * <p>The claim needs no row lock clause: SQLite allows a single writer, so concurrent claims are
 * serialized by the database write lock (waiting up to the connection's busy timeout) and the later
 * claim reads a snapshot that already sees the earlier claim. That only holds while the claim is
 * the only statement in its transaction.
 */
public class SqliteDialect extends EpochMillisDialect {
    private static final String SQLITE_NOW = "CAST(unixepoch('now','subsec') * 1000 AS INTEGER)";
    private static final String CREATE_TABLE =
            """
            CREATE TABLE IF NOT EXISTS %s (
                id INTEGER PRIMARY KEY,
                version INTEGER NOT NULL,
                state TEXT NOT NULL,
                type TEXT NOT NULL,
                params TEXT NOT NULL,
                max_retries INTEGER NOT NULL,
                max_timeout_ms INTEGER NOT NULL,
                created_at INTEGER NOT NULL,
                scheduled_at INTEGER,
                updated_at INTEGER NOT NULL,
                claimed_at INTEGER,
                claimed_by TEXT,
                attempts INTEGER NOT NULL,
                last_error TEXT
            ) STRICT\
            """;

    public SqliteDialect(final String table) {
        super(
                table,
                SQLITE_NOW,
                List.of(
                        CREATE_TABLE.formatted(table),
                        "CREATE INDEX IF NOT EXISTS %1$s_due ON %1$s (state, scheduled_at)"
                                .formatted(table),
                        "CREATE INDEX IF NOT EXISTS %1$s_claims ON %1$s (state, claimed_at)"
                                .formatted(table)),
                "");
    }
}
