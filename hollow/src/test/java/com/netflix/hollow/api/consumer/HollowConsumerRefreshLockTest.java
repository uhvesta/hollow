package com.netflix.hollow.api.consumer;

import com.netflix.hollow.api.producer.HollowProducer;
import com.netflix.hollow.api.producer.fs.HollowInMemoryBlobStager;
import com.netflix.hollow.test.InMemoryBlobStore;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import org.junit.Assert;
import org.junit.Test;

public class HollowConsumerRefreshLockTest {

    @Test
    public void triggerRefreshToRespectsRefreshReadLock() throws Exception {
        InMemoryBlobStore blobStore = new InMemoryBlobStore();
        HollowProducer producer = HollowProducer.withPublisher(blobStore)
                .withBlobStager(new HollowInMemoryBlobStager())
                .build();

        long v1 = producer.runCycle(state -> state.add(1));
        long v2 = producer.runCycle(state -> state.add(2));

        HollowConsumer consumer = HollowConsumer.withBlobRetriever(blobStore).build();
        consumer.triggerRefreshTo(v1);

        CountDownLatch startGate = new CountDownLatch(1);
        AtomicReference<Throwable> readerError = new AtomicReference<>();
        AtomicReference<Throwable> refresherError = new AtomicReference<>();

        Thread reader = new Thread(() -> {
            try {
                startGate.await();
                Lock readLock = consumer.getRefreshLock();
                readLock.lock();
                try {
                    long before = consumer.getCurrentVersionId();
                    Thread.sleep(1);
                    long after = consumer.getCurrentVersionId();
                    Assert.assertEquals("Consumer version changed while refreshLock readLock was held", before, after);
                } finally {
                    readLock.unlock();
                }
            } catch (Throwable t) {
                readerError.set(t);
            }
        }, "test-reader");

        Thread refresher = new Thread(() -> {
            try {
                startGate.await();
                Thread.sleep(1);
                consumer.triggerRefreshTo(v2);
            } catch (Throwable t) {
                refresherError.set(t);
            }
        }, "test-refresher");

        reader.start();
        refresher.start();
        startGate.countDown();
        reader.join();
        refresher.join();

        if (refresherError.get() != null) {
            throw new AssertionError("Refresher failed", refresherError.get());
        }
        if (readerError.get() != null) {
            if (readerError.get() instanceof AssertionError) {
                throw (AssertionError) readerError.get();
            }
            throw new AssertionError("Reader failed", readerError.get());
        }
        Assert.assertEquals(v2, consumer.getCurrentVersionId());
    }
}
