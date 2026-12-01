package uk.co.berdnik.slimjobrunner.store.jdbc;

import uk.co.berdnik.slimjobrunner.core.api.Job;
import uk.co.berdnik.slimjobrunner.core.api.JobDetails;
import uk.co.berdnik.slimjobrunner.core.api.JobOptions;

/** A job claimed by a {@link Dialect}. */
public record JdbcJob(String id, JobDetails details, JobOptions options, int attempts)
        implements Job {}
