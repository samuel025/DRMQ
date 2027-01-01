package com.drmq.broker;

import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.AtomicBatchTopicSlice;
import com.drmq.protocol.ProduceBatchRequest.BatchEntry;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class StandaloneProducerDedupTest {

    @TempDir
    Path dir;

    private LogManager logManager;
    private MessageStore store;
    private StandaloneProducerDedup dedup;

    private void open() throws IOException {
        logManager = new LogManager(dir.toString());
        store = new MessageStore(logManager, new BrokerConfig(9092, dir.toString()));
        dedup = store.standaloneDedup();
        store.recover();
    }

    private void close() throws IOException {
        logManager.close();
    }

    @AfterEach
    void tearDown() throws IOException {
        if (logManager != null) logManager.close();
    }

    private static BatchEntry entry(String payload) {
        return BatchEntry.newBuilder().setPayload(ByteString.copyFromUtf8(payload)).build();
    }

    private static BatchEntry stamped(String payload, long producerId, long sequence) {
        return entry(payload).toBuilder().setProducerId(producerId).setSequence(sequence).build();
    }

    private static ByteString bytes(String s) {
        return ByteString.copyFromUtf8(s);
    }

    @Test
    void aResentSingleMessageIsStoredOnce() throws IOException {
        open();
        long first = dedup.append("t", bytes("a"), null, 0, 7, 1);
        long again = dedup.append("t", bytes("a"), null, 0, 7, 1);
        assertEquals(first, again);
        assertEquals(1, store.getMessageCount("t"));
    }

    @Test
    void differentSequencesAreBothStored() throws IOException {
        open();
        dedup.append("t", bytes("a"), null, 0, 7, 1);
        dedup.append("t", bytes("b"), null, 0, 7, 2);
        assertEquals(2, store.getMessageCount("t"));
    }

    @Test
    void messagesWithoutAProducerIdAreAlwaysStored() throws IOException {
        open();
        dedup.append("t", bytes("a"), null, 0, 0, 0);
        dedup.append("t", bytes("a"), null, 0, 0, 0);
        assertEquals(2, store.getMessageCount("t"));
    }

    @Test
    void aResentBatchIsStoredOnceAndReturnsTheSameBaseOffset() throws IOException {
        open();
        List<BatchEntry> entries = List.of(entry("a"), entry("b"), entry("c"));
        long first = dedup.appendBatch("t", entries, 9, 1);
        long again = dedup.appendBatch("t", entries, 9, 1);
        assertEquals(first, again);
        assertEquals(3, store.getMessageCount("t"));
    }

    @Test
    void aResentBatchThatOverlapsOnlyStoresTheNewEntries() throws IOException {
        open();
        dedup.appendBatch("t", List.of(entry("a"), entry("b")), 9, 1);
        dedup.appendBatch("t", List.of(entry("b"), entry("c")), 9, 2);
        assertEquals(3, store.getMessageCount("t"));
        List<String> payloads = new ArrayList<>();
        for (var m : store.getMessages("t", 0, 10)) payloads.add(m.getPayload().toStringUtf8());
        assertEquals(List.of("a", "b", "c"), payloads);
    }

    @Test
    void entriesCarryingTheirOwnStampAreDeduplicatedIndividually() throws IOException {
        open();
        dedup.appendBatch("t", List.of(stamped("d1", -5, 10), entry("plain")), 0, 0);
        dedup.appendBatch("t", List.of(stamped("d1", -5, 10), stamped("d2", -5, 11)), 0, 0);
        assertEquals(3, store.getMessageCount("t"));
    }

    @Test
    void aResentAtomicBatchIsStoredOnceAndReturnsTheSameOffsets() throws IOException {
        open();
        List<AtomicBatchTopicSlice> slices = List.of(
                AtomicBatchTopicSlice.newBuilder().setTopic("a").addEntries(entry("x")).build(),
                AtomicBatchTopicSlice.newBuilder().setTopic("b").addEntries(entry("y")).build());
        Map<String, Long> first = dedup.appendAtomicBatch(slices, 4, 1);
        Map<String, Long> again = dedup.appendAtomicBatch(slices, 4, 1);
        assertEquals(first, again);
        assertEquals(1, store.getMessageCount("a"));
        assertEquals(1, store.getMessageCount("b"));
    }

    @Test
    void aResendAfterARestartIsStillRecognised() throws IOException {
        open();
        dedup.append("t", bytes("a"), null, 0, 7, 1);
        dedup.appendBatch("t", List.of(entry("b"), entry("c")), 9, 1);
        dedup.appendAtomicBatch(List.of(
                AtomicBatchTopicSlice.newBuilder().setTopic("a").addEntries(entry("x")).build(),
                AtomicBatchTopicSlice.newBuilder().setTopic("b").addEntries(entry("y")).build()), 4, 1);
        long countT = store.getMessageCount("t");
        close();

        open();
        dedup.append("t", bytes("a"), null, 0, 7, 1);
        dedup.appendBatch("t", List.of(entry("b"), entry("c")), 9, 1);
        dedup.appendAtomicBatch(List.of(
                AtomicBatchTopicSlice.newBuilder().setTopic("a").addEntries(entry("x")).build(),
                AtomicBatchTopicSlice.newBuilder().setTopic("b").addEntries(entry("y")).build()), 4, 1);
        assertEquals(countT, store.getMessageCount("t"));
        assertEquals(1, store.getMessageCount("a"));
        assertEquals(1, store.getMessageCount("b"));
    }

    @Test
    void aNewMessageAfterARestartIsNotMistakenForADuplicate() throws IOException {
        open();
        dedup.append("t", bytes("a"), null, 0, 7, 1);
        close();
        open();
        dedup.append("t", bytes("b"), null, 0, 7, 2);
        assertEquals(2, store.getMessageCount("t"));
    }

    @Test
    void concurrentResendsOfTheSameMessageAreStoredOnce() throws Exception {
        open();
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<Long>> results = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            results.add(pool.submit(() -> dedup.append("t", bytes("a"), null, 0, 7, 1)));
        }
        long offset = results.get(0).get(10, TimeUnit.SECONDS);
        for (var f : results) assertEquals(offset, f.get(10, TimeUnit.SECONDS));
        pool.shutdown();
        assertEquals(1, store.getMessageCount("t"));
    }

    @Test
    void differentProducersWithTheSameSequenceAreBothStored() throws IOException {
        open();
        long a = dedup.append("t", bytes("a"), null, 0, 7, 1);
        long b = dedup.append("t", bytes("b"), null, 0, 8, 1);
        assertNotEquals(a, b);
        assertEquals(2, store.getMessageCount("t"));
    }
}
