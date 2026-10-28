package uk.co.berdnik.slimjobrunner.storage.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;

public interface Dialect {
    void createSchema(Connection connection) throws SQLException;

    String newJob(Connection connection, Duration delay, JobDetails details, JobOptions options)
            throws SQLException;

    List<JdbcJob> fetchDueAndClaim(Connection connection, String nodeId, int limit)
            throws SQLException;

    void releaseJob(Connection connection, String nodeId, String id) throws SQLException;

    void markSucceeded(Connection connection, String id) throws SQLException;

    void markFailed(Connection connection, String id, String error) throws SQLException;

    void markRescheduled(
            Connection connection, String nodeId, String id, String error, Duration retryDelay)
            throws SQLException;

    int requeueOrphanedJobs(Connection connection) throws SQLException;
}
