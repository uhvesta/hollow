package com.netflix.hollow.api.consumer.fs;

import com.netflix.hollow.api.producer.fs.HollowFilesystemAnnouncer;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.junit.Assert;
import org.junit.Test;

public class HollowFilesystemAnnouncementWatcherTest {

    @Test
    public void sameTimestampAnnouncementUpdateIsObserved() throws Exception {
        Path publishDir = Files.createTempDirectory("hollow_fs_announce_test");
        try {
            HollowFilesystemAnnouncer announcer = new HollowFilesystemAnnouncer(publishDir);
            Path announceFile = publishDir.resolve(HollowFilesystemAnnouncer.ANNOUNCEMENT_FILENAME);

            announcer.announce(100L);
            FileTime fixedTimestamp = Files.getLastModifiedTime(announceFile);

            List<Runnable> scheduledTasks = new ArrayList<>();
            ScheduledExecutorService manualExecutor = new ScheduledThreadPoolExecutor(1) {
                @Override
                public ScheduledFuture<?> scheduleWithFixedDelay(Runnable command, long initialDelay, long delay, TimeUnit unit) {
                    scheduledTasks.add(command);
                    return super.scheduleWithFixedDelay(() -> {}, 1, 1, TimeUnit.HOURS);
                }
            };

            try {
                HollowFilesystemAnnouncementWatcher watcher = new HollowFilesystemAnnouncementWatcher(publishDir, manualExecutor);
                Assert.assertEquals(100L, watcher.getLatestVersion());
                Assert.assertEquals(1, scheduledTasks.size());
                Runnable watchTask = scheduledTasks.get(0);

                // First poll sees v100 at fixedTimestamp
                watchTask.run();
                Assert.assertEquals(100L, watcher.getLatestVersion());

                // Second announcement occurs within the same filesystem timestamp tick
                announcer.announce(200L);
                Files.setLastModifiedTime(announceFile, fixedTimestamp);

                watchTask.run();
                Assert.assertEquals("Watcher missed announcement written with identical FileTime", 200L, watcher.getLatestVersion());
            } finally {
                manualExecutor.shutdownNow();
            }
        } finally {
            deleteRecursively(publishDir);
        }
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (Files.exists(dir)) {
            Files.walk(dir)
                    .sorted((a, b) -> b.compareTo(a))
                    .forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (IOException ignored) {
                        }
                    });
        }
    }
}
