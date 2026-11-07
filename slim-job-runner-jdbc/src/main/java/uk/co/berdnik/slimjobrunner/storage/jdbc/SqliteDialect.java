package uk.co.berdnik.slimjobrunner.storage.jdbc;

/**
 * SQLite dialect, timestamps are stored as epoch milliseconds in {@code INTEGER} columns.
 *
 * <p>The claim needs no row lock clause: SQLite allows a single writer, so concurrent claims are
 * serialised by the database write lock (waiting up to the connection's busy timeout) and the later
 * claim reads a snapshot that already sees the earlier claim. That only holds while the claim is
 * the only statement in its transaction.
 */
public class SqliteDialect extends EpochMillisDialect {
    private static final String SQLITE_NOW = "CAST(unixepoch('now','subsec') * 1000 AS INTEGER)";

    public SqliteDialect(final String table) {
        super(table, SQLITE_NOW, "INTEGER PRIMARY KEY", "INTEGER", "STRICT", "");
    }
}
