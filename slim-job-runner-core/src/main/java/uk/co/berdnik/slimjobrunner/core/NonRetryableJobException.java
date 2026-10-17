package uk.co.berdnik.slimjobrunner.core;

public final class NonRetryableJobException extends RuntimeException {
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
