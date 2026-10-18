package uk.co.berdnik.slimjobrunner.core.internal;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

public final class Signal {
    private final Semaphore semaphore;

    public Signal() {
        this(new Semaphore(0));
    }

    Signal(final Semaphore semaphore) {
        this.semaphore = semaphore;
    }

    public void send() {
        semaphore.release();
    }

    public void join(final long timeoutMs) {
        try {
            if (semaphore.tryAcquire(timeoutMs, TimeUnit.MILLISECONDS)) {
                semaphore.drainPermits();
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
