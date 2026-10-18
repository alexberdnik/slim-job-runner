package uk.co.berdnik.slimjobrunner.core.api;

import java.io.Serial;

public final class NonRetryableJobException extends RuntimeException {
    @Serial private static final long serialVersionUID = 2281155139814750539L;

    public NonRetryableJobException() {
        super();
    }

    public NonRetryableJobException(final Throwable cause) {
        super(cause);
    }

    public NonRetryableJobException(final String message) {
        super(message);
    }

    public NonRetryableJobException(final String message, final Throwable cause) {
        super(message, cause);
    }
}
