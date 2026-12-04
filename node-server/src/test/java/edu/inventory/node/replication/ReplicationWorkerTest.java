package edu.inventory.node.replication;

import edu.inventory.node.config.NodeProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ReplicationWorkerTest {

    private final ReplicationSender sender = mock(ReplicationSender.class);
    private final ReplicationWorker worker = new ReplicationWorker(new NodeProperties("S1", "PRIMARY", 9101), sender, true);
    private final CountDownLatch releaseS2 = new CountDownLatch(1);

    @AfterEach void tearDown() {
        releaseS2.countDown();
        worker.stop();
    }

    /** A destination blocked in a send (for example waiting on its deadline) does not delay another. */
    @Test void blockedDestinationDoesNotDelayOtherDestinations() throws InterruptedException {
        CountDownLatch s2Started = new CountDownLatch(1);
        CountDownLatch s3Drained = new CountDownLatch(1);
        when(sender.activeDestinations()).thenReturn(List.of("S2", "S3"));
        when(sender.dispatchDestination("S2")).thenAnswer(invocation -> {
            s2Started.countDown();
            releaseS2.await();
            return false;
        });
        when(sender.dispatchDestination("S3")).thenAnswer(invocation -> {
            s3Drained.countDown();
            return false;
        });

        worker.start();
        worker.wakeUp();

        assertTrue(s2Started.await(5, TimeUnit.SECONDS), "S2 was not dispatched");
        assertTrue(s3Drained.await(5, TimeUnit.SECONDS), "S3 waited for the blocked S2 send");
    }
}
