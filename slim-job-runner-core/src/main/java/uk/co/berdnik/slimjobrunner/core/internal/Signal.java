package uk.co.berdnik.slimjobrunner.core.internal;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

final class Signal {
    private final Semaphore semaphore;

    Signal() {
        this(new Semaphore(0));
    }

    Signal(final Semaphore semaphore) {
        this.semaphore = semaphore;
    }

    void send() {
        semaphore.release();
    }

    void join(final long timeoutMs) {
        try {
            if (semaphore.tryAcquire(timeoutMs, TimeUnit.MILLISECONDS)) {
                semaphore.drainPermits();
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
