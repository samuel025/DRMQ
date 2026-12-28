package com.drmq.broker;

import com.drmq.broker.persistence.InfinityLogResolver;
import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.StoredMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Reads through a MessageStore whose old segments have been archived to (a fake) S3. */
class TieredStorageReadTest {

    @TempDir
    Path tempDir;

    /** An in-memory bucket. */
    static class FakeS3 implements S3Client {
        final TreeMap<String, byte[]> objects = new TreeMap<>();
        final AtomicInteger lists = new AtomicInteger();
        final AtomicInteger gets = new AtomicInteger();

        public String serviceName() { return "s3"; }
        public void close() { }

        public PutObjectResponse putObject(PutObjectRequest r, Path p) {
            try {
                synchronized (objects) { objects.put(r.key(), Files.readAllBytes(p)); }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            return PutObjectResponse.builder().build();
        }

        public ListObjectsV2Response listObjectsV2(ListObjectsV2Request r) {
            lists.incrementAndGet();
            List<S3Object> contents = new ArrayList<>();
            synchronized (objects) {
                for (String k : objects.keySet()) {
                    if (k.startsWith(r.prefix())) contents.add(S3Object.builder().key(k).build());
                }
            }
            return ListObjectsV2Response.builder().contents(contents).isTruncated(false).build();
        }

        public GetObjectResponse getObject(GetObjectRequest r, Path dest) {
            gets.incrementAndGet();
            try {
                synchronized (objects) { Files.write(dest, objects.get(r.key())); }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            return GetObjectResponse.builder().build();
        }
    }

    private static final int MESSAGES = 40;

    private FakeS3 s3;
    private LogManager logManager;
    private MessageStore store;

    /** 40 messages over ~10 small segments, then every segment but the active one archived and deleted locally. */
    private void archivedStore() throws Exception {
        BrokerConfig config = BrokerConfig.fromArgs(new String[]{
                "--id", "n", "--port", "9092", "--data-dir", tempDir.toString(), "--s3-archive-bucket", "b"});
        config.setLogSegmentBytes(300);
        config.setLogRetentionMs(200);
        logManager = new LogManager(config);
        store = new MessageStore(logManager, config);
        s3 = new FakeS3();
        Field client = MessageStore.class.getDeclaredField("s3Client");
        client.setAccessible(true);
        client.set(store, s3);
        Field resolver = MessageStore.class.getDeclaredField("infinityLogResolver");
        resolver.setAccessible(true);
        resolver.set(store, new InfinityLogResolver(s3, config, logManager));

        for (int i = 0; i < MESSAGES; i++) {
            store.append("t", new byte[40], null, System.currentTimeMillis(), -1L);
        }
        Thread.sleep(400);
        store.cleanupOldSegments();
        assertTrue(s3.objects.size() >= 5, "premise: several segments were archived, got " + s3.objects.size());
        assertEquals(1, logManager.getAllSegments().get("t").size(), "premise: only the active segment is local");
    }

    /** Runs a read on a daemon thread so a hang fails the test instead of blocking the build. */
    private List<StoredMessage> read(long from, int max) throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "tiered-read");
            t.setDaemon(true);
            return t;
        });
        try {
            return pool.submit(() -> store.getMessages("t", from, max)).get(10, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            fail("read from " + from + " did not return (S3 lists so far: " + s3.lists.get() + ")");
            return null;
        } finally {
            pool.shutdownNow();
        }
    }

    private void assertOffsets(List<StoredMessage> messages, long first, int count) {
        assertEquals(count, messages.size());
        for (int i = 0; i < count; i++) {
            assertEquals(first + i, messages.get(i).getOffset());
        }
    }

    @Test
    void aReadAtTheTailReturnsInsteadOfLoopingThroughTheArchive() throws Exception {
        archivedStore();
        try {
            // Asks for more than exists, so the read runs off the end of the last segment.
            long activeBase = logManager.getAllSegments().get("t").firstKey();
            List<StoredMessage> tail = read(activeBase, 1000);
            assertOffsets(tail, activeBase, (int) (MESSAGES - activeBase));
            assertTrue(s3.lists.get() < 5, "a tail read must not keep listing the archive, listed " + s3.lists.get());
            assertEquals(0, s3.gets.get(), "a tail read needs nothing from the archive");
        } finally {
            logManager.close();
        }
    }

    @Test
    void archivedHistoryCanStillBeReadFromTheStart() throws Exception {
        archivedStore();
        try {
            assertOffsets(read(0, 1000), 0, MESSAGES);
        } finally {
            logManager.close();
        }
    }

    @Test
    void aReadCrossesAGapBetweenARestoredSegmentAndArchivedOnes() throws Exception {
        archivedStore();
        try {
            // Restore only a segment in the middle, so the local segments are: restored, (archived gap), active.
            assertEquals(1, read(20, 1).size());
            assertTrue(logManager.getAllSegments().get("t").size() >= 2);
            assertOffsets(read(20, 1000), 20, MESSAGES - 20);
        } finally {
            logManager.close();
        }
    }
}
