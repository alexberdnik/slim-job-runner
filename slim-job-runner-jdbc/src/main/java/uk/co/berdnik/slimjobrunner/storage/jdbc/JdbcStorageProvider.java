package uk.co.berdnik.slimjobrunner.storage.jdbc;

import static java.util.Objects.requireNonNull;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import javax.sql.DataSource;
import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;
import uk.co.berdnik.slimjobrunner.core.spi.StorageException;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;

/** JDBC-based storage provider. */
public final class JdbcStorageProvider implements StorageProvider {
    private static final System.Logger LOGGER =
            System.getLogger(JdbcStorageProvider.class.getName());

    private static final Comparator<JdbcJob> DUE_ORDER =
            Comparator.comparing(
                            JdbcJob::scheduledAt, Comparator.nullsLast(Comparator.naturalOrder()))
                    .thenComparing(JdbcJob::createdAt);

    private final String nodeId;
    private final DataSource dataSource;
    private final Dialect dialect;

    public JdbcStorageProvider(
            final String nodeId, final String table, final DataSource dataSource) {
        this(nodeId, dataSource, new SqliteDialect(table));
    }

    public JdbcStorageProvider(
            final String nodeId, final DataSource dataSource, final Dialect dialect) {
        this.nodeId = requireNonNull(nodeId, "nodeId");
        this.dataSource = requireNonNull(dataSource, "dataSource");
        this.dialect = requireNonNull(dialect, "dialect");
        createSchema();
    }

    @Override
    public String newJob(final Duration delay, final JobDetails details, final JobOptions options) {
        return execute(connection -> dialect.newJob(connection, delay, details, options));
    }

    @Override
    public List<Job> fetchDueAndClaim(final int limit) {
        if (limit <= 0) {
            return List.of();
        }
        return execute(
                connection -> {
                    final var claimed =
                            new ArrayList<>(dialect.fetchDueAndClaim(connection, nodeId, limit));
                    claimed.sort(DUE_ORDER);
                    return List.copyOf(claimed);
                });
    }

    @Override
    public void release(final String id) {
        execute(
                connection -> {
                    dialect.releaseJob(connection, nodeId, id);
                    return 0;
                });
    }

    @Override
    public void markSucceeded(final String id) {
        execute(
                connection -> {
                    dialect.markSucceeded(connection, id);
                    return 0;
                });
    }

    @Override
    public void markFailed(final String id, final String error) {
        execute(
                connection -> {
                    dialect.markFailed(connection, id, error);
                    return 0;
                });
    }

    @Override
    public void markRescheduled(final String id, final String error, final Duration retryDelay) {
        if (retryDelay.isNegative()) {
            throw new IllegalArgumentException("retryDelay must not be negative");
        }
        execute(
                connection -> {
                    dialect.markRescheduled(connection, nodeId, id, error, retryDelay);
                    return 0;
                });
    }

    @Override
    public int requeueOrphanedJobs() {
        return execute(dialect::requeueOrphanedJobs);
    }

    private <T> T execute(final SqlBlock<T> block) {
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                final var result = block.execute(connection);
                connection.commit();
                return result;
            } catch (final SQLException | RuntimeException e) {
                try {
                    connection.rollback();
                } catch (final SQLException ex) {
                    e.addSuppressed(ex);
                }
                throw e;
            }
        } catch (final SQLException e) {
            throw new StorageException(e);
        }
    }

    private void createSchema() {
        try (var connection = dataSource.getConnection()) {
            dialect.createSchema(connection);
        } catch (final SQLException e) {
            throw new StorageException(e);
        }
    }

    @FunctionalInterface
    private interface SqlBlock<T> {
        T execute(Connection connection) throws SQLException;
    }
}
