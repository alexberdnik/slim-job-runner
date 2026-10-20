package uk.co.berdnik.slimjobrunner.core.api;

public interface Job {
    String id();

    JobDetails details();

    JobOptions options();

    int attempts();
}
