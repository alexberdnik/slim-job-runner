package uk.co.berdnik.slimjobrunner.core;

import java.util.Map;

public record JobDetails(String type, Map<String, Object> params) {}
