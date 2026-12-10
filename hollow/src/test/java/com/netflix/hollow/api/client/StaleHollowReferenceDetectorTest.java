package com.netflix.hollow.api.client;

import com.netflix.hollow.api.consumer.HollowConsumer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Assert;
import org.junit.Test;

public class StaleHollowReferenceDetectorTest {

    @Test
    public void startMonitoringDoesNotSpawnDuplicateThreads() throws Exception {
        StaleHollowReferenceDetector detector = new StaleHollowReferenceDetector(
                HollowConsumer.ObjectLongevityConfig.DEFAULT_CONFIG,
                HollowConsumer.ObjectLongevityDetector.DEFAULT_DETECTOR);

        String prefix = "hollow | StaleHollowReferenceDetector | monitor";
        List<Thread> before = findMonitorThreads(prefix);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        AtomicReference<Throwable> error = new AtomicReference<>();

        Runnable starter = () -> {
            try {
                ready.countDown();
                go.await();
                detector.startMonitoring();
            } catch (Throwable t) {
                error.set(t);
            }
        };

        Thread t1 = new Thread(starter, "starter-1");
        Thread t2 = new Thread(starter, "starter-2");
        t1.start();
        t2.start();
        ready.await();
        go.countDown();
        t1.join();
        t2.join();

        if (error.get() != null) {
            throw new AssertionError(error.get());
        }

        List<Thread> after = findMonitorThreads(prefix);
        List<Thread> created = new ArrayList<>();
        for (Thread t : after) {
            if (!before.contains(t)) {
                created.add(t);
            }
        }
        try {
            Assert.assertEquals("Expected exactly 1 monitor thread to be started, found: " + created,
                    1, created.size());
        } finally {
            for (Thread t : created) {
                t.interrupt();
            }
        }
    }

    @Test
    public void interruptedMonitorThreadExitsCleanly() throws Exception {
        StaleHollowReferenceDetector detector = new StaleHollowReferenceDetector(
                HollowConsumer.ObjectLongevityConfig.DEFAULT_CONFIG,
                HollowConsumer.ObjectLongevityDetector.DEFAULT_DETECTOR);

        String prefix = "hollow | StaleHollowReferenceDetector | monitor";
        List<Thread> before = findMonitorThreads(prefix);

        detector.startMonitoring();

        List<Thread> after = findMonitorThreads(prefix);
        Thread created = null;
        for (Thread t : after) {
            if (!before.contains(t)) {
                created = t;
                break;
            }
        }
        Assert.assertNotNull("Expected monitor thread to be running", created);

        created.interrupt();
        created.join(2000L);
        Assert.assertFalse("Interrupted monitor thread should exit instead of busy-spinning", created.isAlive());
    }

    private static List<Thread> findMonitorThreads(String prefix) {
        List<Thread> result = new ArrayList<>();
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (t.getName().contains(prefix) && t.isAlive()) {
                result.add(t);
            }
        }
        return result;
    }
}
