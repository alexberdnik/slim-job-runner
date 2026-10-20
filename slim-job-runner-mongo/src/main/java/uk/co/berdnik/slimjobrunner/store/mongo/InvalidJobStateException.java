package uk.co.berdnik.slimjobrunner.store.mongo;

import uk.co.berdnik.slimjobrunner.core.spi.StorageException;

public final class InvalidJobStateException extends StorageException {
    public InvalidJobStateException(String message) {
        super(message);
    }
}
