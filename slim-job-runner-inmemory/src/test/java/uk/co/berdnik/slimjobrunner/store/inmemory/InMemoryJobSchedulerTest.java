package uk.co.berdnik.slimjobrunner.store.inmemory;

import java.time.Clock;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import uk.co.berdnik.slimjobrunner.core.spi.StorageProvider;
import uk.co.berdnik.slimjobrunner.store.tck.JobSchedulerContractTest;

/** Runs the scheduler contract against {@link InMemoryStorageProvider}. */
final class InMemoryJobSchedulerTest extends JobSchedulerContractTest {

    private final ConcurrentMap<String, InMemoryStorageProvider.StoredJob> jobs =
            new ConcurrentHashMap<>();

    @Override
    protected StorageProvider createProvider(final String nodeId) {
        return new InMemoryStorageProvider(nodeId, jobs, Clock.systemUTC());
    }

    @Override
    protected void clearStorage() {
        jobs.clear();
    }

    /** The provider removes a job once it is completed. */
    @Override
    protected boolean isFinished(final String id) {
        return !jobs.containsKey(id);
    }
}
