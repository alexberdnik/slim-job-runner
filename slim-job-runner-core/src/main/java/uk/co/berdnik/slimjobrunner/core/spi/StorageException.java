package uk.co.berdnik.slimjobrunner.core.spi;

import java.io.Serial;

public class StorageException extends RuntimeException {
    @Serial private static final long serialVersionUID = 6001167958083176677L;

    public StorageException() {}

    public StorageException(final String message) {
        super(message);
    }

    public StorageException(final String message, final Throwable cause) {
        super(message, cause);
    }

    public StorageException(final Throwable cause) {
        super(cause);
    }
}
