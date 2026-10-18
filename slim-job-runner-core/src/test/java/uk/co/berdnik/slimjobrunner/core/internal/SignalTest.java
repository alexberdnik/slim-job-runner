package uk.co.berdnik.slimjobrunner.core.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.Semaphore;
import org.junit.jupiter.api.Test;

class SignalTest {

    @Test
    void sendReleasesOnePermit() {
        final var semaphore = new Semaphore(0);
        final var signal = new Signal(semaphore);

        signal.send();

        assertEquals(1, semaphore.availablePermits());
    }

    @Test
    void joinConsumesSignalAndDrainsRemainingPermits() {
        final var semaphore = new Semaphore(3);
        final var signal = new Signal(semaphore);

        signal.join(0);

        assertEquals(0, semaphore.availablePermits());
    }

    @Test
    void joinDoesNothingWhenNoPermitIsAvailable() {
        final var semaphore = new Semaphore(0);
        final var signal = new Signal(semaphore);

        signal.join(0);

        assertEquals(0, semaphore.availablePermits());
    }

    @Test
    void joinRestoresInterruptStatus() {
        final var semaphore = new Semaphore(0);
        final var signal = new Signal(semaphore);
        Thread.currentThread().interrupt();

        try {
            signal.join(100);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }
}
