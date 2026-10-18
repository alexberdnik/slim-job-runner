package uk.co.berdnik.slimjobrunner.core.api;

public interface Job {
    String id();

    JobDetails details();

    JobOptions options();

    int attempts();

    enum State {
        SCHEDULED,
        PROCESSING,
        SUCCEEDED,
        FAILED
    }
}
