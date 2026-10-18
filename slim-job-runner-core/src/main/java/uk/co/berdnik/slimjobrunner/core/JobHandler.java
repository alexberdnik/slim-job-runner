package uk.co.berdnik.slimjobrunner.core;

import java.util.Map;

public interface JobHandler {
    void handle(String type, Map<String, Object> params) throws NonRetryableJobException;
}
