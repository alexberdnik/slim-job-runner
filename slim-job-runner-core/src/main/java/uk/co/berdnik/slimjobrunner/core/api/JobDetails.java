package uk.co.berdnik.slimjobrunner.core.api;

import static java.util.Objects.requireNonNull;

import java.util.Map;

public record JobDetails(String type, Map<String, Object> params) {
    public JobDetails {
        requireNonNull(type);
        requireNonNull(params);
    }
}
