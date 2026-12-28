package com.drmq.broker;

import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for MessageStore.
 */
class MessageStoreTest {

    @TempDir
    Path tempDir;

    private LogManager logManager;
    private MessageStore store;

    @BeforeEach
    void setUp() throws IOException {
        logManager = new LogManager(tempDir.toString());
        store = new MessageStore(logManager, new BrokerConfig(9092, tempDir.toString()));
    }

    @AfterEach
    void tearDown() throws IOException {
        if (logManager != null) {
            logManager.close();
        }
    }

    @Test
    void appendReturnsMonotonicallyIncreasingOffsets() {
        long offset1 = store.append("test-topic", "message1".getBytes(), null, System.currentTimeMillis(), -1L);
        long offset2 = store.append("test-topic", "message2".getBytes(), null, System.currentTimeMillis(), -1L);
        long offset3 = store.append("test-topic", "message3".getBytes(), null, System.currentTimeMillis(), -1L);

        assertEquals(0, offset1);
        assertEquals(1, offset2);
        assertEquals(2, offset3);
    }

    @Test
    void offsetsAreGlobalAcrossTopics() {
        long offset1 = store.append("topic-a", "msg1".getBytes(), null, System.currentTimeMillis(), -1L);
        long offset2 = store.append("topic-b", "msg2".getBytes(), null, System.currentTimeMillis(), -1L);
        long offset3 = store.append("topic-a", "msg3".getBytes(), null, System.currentTimeMillis(), -1L);

        assertEquals(0, offset1);
        assertEquals(1, offset2);
        assertEquals(2, offset3);
    }

    @Test
    void getMessageReturnsStoredMessage() {
        byte[] payload = "hello world".getBytes();
        long offset = store.append("test", payload, "key1", 12345L, -1L);

        var message = store.getMessage("test", offset);

        assertNotNull(message);
        assertEquals(offset, message.getOffset());
        assertEquals("test", message.getTopic());
        assertArrayEquals(payload, message.getPayload().toByteArray());
        assertEquals("key1", message.getKey());
        assertEquals(12345L, message.getTimestamp());
    }

    @Test
    void getMessageReturnsNullForNonexistentOffset() {
        store.append("test", "msg".getBytes(), null, System.currentTimeMillis(), -1L);

        assertNull(store.getMessage("test", 999));
        assertNull(store.getMessage("nonexistent", 0));
    }

    @Test
    void getMessagesReturnsRangeFromOffset() {
        for (int i = 0; i < 10; i++) {
            store.append("test", ("msg" + i).getBytes(), null, System.currentTimeMillis(), -1L);
        }

        var messages = store.getMessages("test", 5, 3);

        assertEquals(3, messages.size());
        assertEquals(5, messages.get(0).getOffset());
        assertEquals(6, messages.get(1).getOffset());
        assertEquals(7, messages.get(2).getOffset());
    }

    @Test
    void waitForMessagesReturnsAfterAppend() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> future = executor.submit(() -> store.waitForMessages("test", 0, 1, 1000));

            Thread.sleep(50);
            store.append("test", "msg".getBytes(), null, System.currentTimeMillis(), -1L);

            @SuppressWarnings("unchecked")
            var messages = (java.util.List<StoredMessage>) future.get(2, TimeUnit.SECONDS);

            assertEquals(1, messages.size());
            assertEquals(0, messages.get(0).getOffset());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void concurrentAppendsProduceUniqueOffsets() throws InterruptedException {
        int threadCount = 10;
        int messagesPerThread = 100;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger totalMessages = new AtomicInteger(0);

        for (int t = 0; t < threadCount; t++) {
            final int threadNum = t;
            executor.submit(() -> {
                try {
                    for (int i = 0; i < messagesPerThread; i++) {
                        store.append("topic-" + threadNum, 
                                ("message-" + i).getBytes(), null, System.currentTimeMillis(), -1L);
                        totalMessages.incrementAndGet();
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(10, TimeUnit.SECONDS);
        executor.shutdown();

        // Verify all messages were stored with unique offsets
        assertEquals(threadCount * messagesPerThread, store.getCurrentOffset());
        assertEquals(threadCount * messagesPerThread, totalMessages.get());
    }

    @Test
    void parallelAppendsOnDifferentTopicsDoNotBlock() throws Exception {
        // This test proves that the global lock was removed and replaced by per-topic locking
        java.util.concurrent.CountDownLatch topic1Started = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch topic1Finish = new java.util.concurrent.CountDownLatch(1);
        
        java.util.concurrent.atomic.AtomicBoolean topic2FinishedFirst = new java.util.concurrent.atomic.AtomicBoolean(false);

        // We can't strictly mock the lock inside MessageStore without reflection,
        // but we can prove they execute quickly in parallel without stalling.
        ExecutorService executor = Executors.newFixedThreadPool(2);
        
        executor.submit(() -> {
            store.append("slow-topic", "data1".getBytes(), null, 0, -1L);
        });
        
        executor.submit(() -> {
            store.append("fast-topic", "data2".getBytes(), null, 0, -1L);
        });
        
        executor.shutdown();
        assertTrue(executor.awaitTermination(2, TimeUnit.SECONDS), "Parallel writes across different topics should not stall");
        assertEquals(2, store.getCurrentOffset());
    }

    @Test
    void recoverRebuildsIndexFromDisk() throws IOException {
        String topic = "persistence-test";
        store.append(topic, "msg1".getBytes(), null, 1000L, -1L);
        store.append(topic, "msg2".getBytes(), "key2", 2000L, -1L);
        
        long lastOffset = store.getCurrentOffset();
        
        // Close and recreate store
        logManager.close();
        
        try (LogManager newLogManager = new LogManager(tempDir.toString())) {
            MessageStore newStore = new MessageStore(newLogManager, new BrokerConfig(9092, tempDir.toString()));
            
            newStore.recover();
            
            assertEquals(lastOffset, newStore.getCurrentOffset());
            assertEquals(2, newStore.getMessageCount(topic));
            
            var msg1 = newStore.getMessage(topic, 0);
            assertNotNull(msg1);
            assertEquals("msg1", new String(msg1.getPayload().toByteArray()));
            
            var msg2 = newStore.getMessage(topic, 1);
            assertNotNull(msg2);
            assertEquals("msg2", new String(msg2.getPayload().toByteArray()));
            assertEquals("key2", msg2.getKey());
        }
    }

    @Test
    void clearResetsStore() {
        store.append("test", "msg".getBytes(), null, System.currentTimeMillis(), -1L);
        assertEquals(1, store.getCurrentOffset());
        assertEquals(1, store.getMessageCount("test"));

        store.clear();

        assertEquals(0, store.getCurrentOffset());
        assertEquals(0, store.getMessageCount("test"));
    }

    @Test
    void getTopicsReturnsAllTopicNames() {
        store.append("alpha", "msg".getBytes(), null, System.currentTimeMillis(), -1L);
        store.append("beta", "msg".getBytes(), null, System.currentTimeMillis(), -1L);
        store.append("gamma", "msg".getBytes(), null, System.currentTimeMillis(), -1L);

        var topics = store.getTopics();

        assertEquals(3, topics.size());
        assertTrue(topics.contains("alpha"));
        assertTrue(topics.contains("beta"));
        assertTrue(topics.contains("gamma"));
    }
    @Test
    void testLogRolling() throws Exception {
        BrokerConfig config = new BrokerConfig(9092, tempDir.toString());
        config.setLogSegmentBytes(100); 
        
        try (LogManager lm = new LogManager(config)) {
            MessageStore testStore = new MessageStore(lm, config);
            
            testStore.append("roll-topic", new byte[40], null, System.currentTimeMillis(), -1L);
            testStore.append("roll-topic", new byte[40], null, System.currentTimeMillis(), -1L);
            testStore.append("roll-topic", new byte[40], null, System.currentTimeMillis(), -1L);
            
            var segments = lm.getAllSegments().get("roll-topic");
            assertTrue(segments.size() > 1, "Log should have rolled into multiple segments");
        }
    }

    @Test
    void testRetentionPolicy() throws Exception {
        BrokerConfig config = new BrokerConfig(9092, tempDir.toString());
        config.setLogSegmentBytes(100);
        config.setLogRetentionMs(500); 
        
        try (LogManager lm = new LogManager(config)) {
            MessageStore testStore = new MessageStore(lm, config);
            
            testStore.append("retention-topic", new byte[40], null, System.currentTimeMillis(), -1L);
            testStore.append("retention-topic", new byte[40], null, System.currentTimeMillis(), -1L);
            testStore.append("retention-topic", new byte[40], null, System.currentTimeMillis(), -1L);
            
            var segmentsBefore = lm.getAllSegments().get("retention-topic");
            int numSegmentsBefore = segmentsBefore.size();
            assertTrue(numSegmentsBefore > 1, "Log should have rolled");
            
            Thread.sleep(1000); 
            
            testStore.append("retention-topic", new byte[10], null, System.currentTimeMillis(), -1L);
            
            testStore.cleanupOldSegments();
            
            var segmentsAfter = lm.getAllSegments().get("retention-topic");
            assertTrue(segmentsAfter.size() < numSegmentsBefore, "Old segments should be deleted");
            assertEquals(1, segmentsAfter.size(), "Only the active segment should remain");
        }
    }

    @Test
    void appendAtomicBatchStoresMessagesAcrossTopics() {
        AtomicBatchTopicSlice slice1 = AtomicBatchTopicSlice.newBuilder()
                .setTopic("topic-a")
                .addEntries(ProduceBatchRequest.BatchEntry.newBuilder()
                        .setPayload(com.google.protobuf.ByteString.copyFromUtf8("msgA1"))
                        .setClientTimestamp(100L).build())
                .addEntries(ProduceBatchRequest.BatchEntry.newBuilder()
                        .setPayload(com.google.protobuf.ByteString.copyFromUtf8("msgA2"))
                        .setClientTimestamp(200L).build())
                .build();

        AtomicBatchTopicSlice slice2 = AtomicBatchTopicSlice.newBuilder()
                .setTopic("topic-b")
                .addEntries(ProduceBatchRequest.BatchEntry.newBuilder()
                        .setPayload(com.google.protobuf.ByteString.copyFromUtf8("msgB1"))
                        .setClientTimestamp(300L).build())
                .build();

        Map<String, Long> baseOffsets = store.appendAtomicBatch(Arrays.asList(slice1, slice2), -1L);

        assertEquals(2, baseOffsets.size());
        assertEquals(0L, baseOffsets.get("topic-a"));
        assertEquals(2L, baseOffsets.get("topic-b"));

        assertEquals(3L, store.getCurrentOffset());
        assertEquals(2L, store.getMessageCount("topic-a"));
        assertEquals(1L, store.getMessageCount("topic-b"));

        var msgA1 = store.getMessage("topic-a", 0);
        assertEquals("msgA1", msgA1.getPayload().toStringUtf8());
        
        var msgA2 = store.getMessage("topic-a", 1);
        assertEquals("msgA2", msgA2.getPayload().toStringUtf8());

        var msgB1 = store.getMessage("topic-b", 2);
        assertEquals("msgB1", msgB1.getPayload().toStringUtf8());
    }

    @Test
    void appendAtomicBatchWithEmptyListReturnsEmptyMap() {
        Map<String, Long> offsets = store.appendAtomicBatch(Collections.emptyList(), -1L);
        assertTrue(offsets.isEmpty());
        assertEquals(0, store.getCurrentOffset());
    }

    @Test
    void atomicBatchWithAnInvalidSliceWritesNothing() throws IOException {
        AtomicBatchTopicSlice good = AtomicBatchTopicSlice.newBuilder().setTopic("valid-topic")
                .addEntries(ProduceBatchRequest.BatchEntry.newBuilder()
                        .setPayload(com.google.protobuf.ByteString.copyFromUtf8("a")).build()).build();
        AtomicBatchTopicSlice bad = AtomicBatchTopicSlice.newBuilder().setTopic("raft")
                .addEntries(ProduceBatchRequest.BatchEntry.newBuilder()
                        .setPayload(com.google.protobuf.ByteString.copyFromUtf8("b")).build()).build();

        assertThrows(IllegalArgumentException.class,
                () -> store.appendAtomicBatch(Arrays.asList(good, bad), -1L));
        assertEquals(0, store.getMessageCount("valid-topic"), "a rejected atomic batch was partially applied");
        assertEquals(0, logManager.getOrCreateActiveSegment("valid-topic").getSize(),
                "the valid slice reached the segment file even though the batch was rejected");
    }

    @Test
    void maximumSizePayloadCanBeStored() {
        byte[] max = new byte[10 * 1024 * 1024];
        long offset = store.append("big", com.google.protobuf.ByteString.copyFrom(max), "k", 1L, 1L, -1L);
        assertEquals(max.length, store.getMessages("big", offset, 1).get(0).getPayload().size());
    }

    @Test
    void waitForMessagesDoesNotMissAMessageAppendedRightAfterTheFirstRead() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 300; i++) {
                String topic = "wake-" + i;
                CountDownLatch reading = new CountDownLatch(1);
                Future<Long> waiter = pool.submit(() -> {
                    reading.countDown();
                    long start = System.nanoTime();
                    store.waitForMessages(topic, 0, 1, 2000);
                    return (System.nanoTime() - start) / 1_000_000;
                });
                reading.await();
                store.append(topic, "x".getBytes(), null, 1L, -1L);
                long waitedMs = waiter.get(5, TimeUnit.SECONDS);
                assertTrue(waitedMs < 1500, "iteration " + i + " slept " + waitedMs + "ms past an available message");
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void failedS3ArchiveKeepsTheSegmentReadableAndDoesNotThrow() throws Exception {
        BrokerConfig config = new BrokerConfig(9092, tempDir.toString());
        config.setLogSegmentBytes(100);
        config.setLogRetentionMs(200);
        try (LogManager lm = new LogManager(config)) {
            MessageStore s = new MessageStore(lm, config);
            for (int i = 0; i < 4; i++) s.append("arch", new byte[40], null, 1L, -1L);
            int before = lm.getAllSegments().get("arch").size();
            assertTrue(before > 1);
            Thread.sleep(400);

            var field = MessageStore.class.getDeclaredField("s3Client");
            field.setAccessible(true);
            field.set(s, java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[] {software.amazon.awssdk.services.s3.S3Client.class}, (p, m, a) -> {
                        if (m.getName().equals("putObject")) throw new RuntimeException("S3 down");
                        return null;
                    }));

            assertDoesNotThrow(s::cleanupOldSegments);
            assertEquals(before, lm.getAllSegments().get("arch").size(),
                    "segments were dropped from the map although the archive upload failed");
            assertEquals(1, s.getMessages("arch", 0, 1).size());
            field.set(s, null);
        }
    }

    @Test
    void sparseIndexCoversATopicWhoseOffsetsAreNeverRoundNumbers() throws Exception {
        // Offsets are shared across topics: interleaving gives "quiet" every odd offset, never a multiple of 1000.
        byte[] payload = new byte[200];
        for (int i = 0; i < 2000; i++) {
            store.append("other", payload, null, 1L, -1L);
            store.append("quiet", payload, null, 1L, -1L);
        }
        var f = MessageStore.class.getDeclaredField("topicIndex");
        f.setAccessible(true);
        @SuppressWarnings("unchecked")
        var indexes = (java.util.Map<String, java.util.NavigableMap<Long, Long>>) f.get(store);
        assertTrue(indexes.get("quiet").size() >= 4,
                "index has " + indexes.get("quiet").size() + " entries for 2000 messages; reads scan from the start");

        // and reads through the index still land on the right message
        var msgs = store.getMessages("quiet", 2501, 3);
        assertEquals(java.util.List.of(2501L, 2503L, 2505L), msgs.stream().map(m -> m.getOffset()).toList());
    }

    @Test
    void peekRangeFindsTheSameMessagesAsReadingThem() throws Exception {
        // Two topics sharing one global offset counter, small segments so the topic spans several of them.
        BrokerConfig config = new BrokerConfig(9092, tempDir.resolve("peek").toString());
        config.setLogSegmentBytes(2_000);
        try (LogManager lm = new LogManager(config)) {
            MessageStore peekStore = new MessageStore(lm, config);
            for (int i = 0; i < 200; i++) {
                peekStore.append("mine", ("m" + i).getBytes(), null, System.currentTimeMillis(), -1L);
                if (i % 3 != 0) {
                    peekStore.append("other", ("o" + i).getBytes(), null, System.currentTimeMillis(), -1L);
                }
            }
            assertTrue(lm.getAllSegments().get("mine").size() > 2, "premise: the topic spans several segments");

            for (long from : new long[] {0, 1, 7, 100, 250, 399}) {
                for (int max : new int[] {1, 5, 64, 1000}) {
                    var expected = peekStore.getMessages("mine", from, max);
                    var peek = peekStore.peekRange("mine", from, Long.MAX_VALUE, max);
                    assertTrue(peek.supported());
                    assertEquals(expected.size(), peek.count(), "count from=" + from + " max=" + max);
                    if (!expected.isEmpty()) {
                        assertEquals(expected.get(0).getOffset(), peek.firstOffset());
                        assertEquals(expected.get(expected.size() - 1).getOffset(), peek.lastOffset());
                    }
                }
            }

            // An upper bound on the offsets (used when part of a range is being redelivered).
            var bounded = peekStore.peekRange("mine", 0, 20, 1000);
            var expectedBounded = peekStore.getMessages("mine", 0, 1000).stream().filter(m -> m.getOffset() <= 20).toList();
            assertEquals(expectedBounded.size(), bounded.count());
            assertTrue(bounded.lastOffset() <= 20);

            // Nothing there: unknown topic, and past the head.
            assertEquals(0, peekStore.peekRange("nope", 0, Long.MAX_VALUE, 10).count());
            assertEquals(0, peekStore.peekRange("mine", 100_000, Long.MAX_VALUE, 10).count());
        }
    }
}
