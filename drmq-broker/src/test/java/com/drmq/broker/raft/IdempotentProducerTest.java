package com.drmq.broker.raft;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.MessageStore;
import com.drmq.broker.OffsetManager;
import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.ProduceBatchRequest;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** A single-node cluster: the retry of a sequenced write must not be stored twice. */
class IdempotentProducerTest {

    @TempDir Path tempDir;
    private LogManager logManager;
    private MessageStore store;
    private RaftNode node;

    @BeforeEach
    void start() throws Exception {
        logManager = new LogManager(tempDir.toString());
        store = new MessageStore(logManager, new BrokerConfig(9092, tempDir.toString()));
        var peer2 = new BrokerConfig.PeerAddress("n2", "localhost", 9093);
        var peer3 = new BrokerConfig.PeerAddress("n3", "localhost", 9094);
        node = new RaftNode("n1", 9092, List.of(peer2, peer3), store, new OffsetManager(tempDir.toString()), tempDir);
        for (String peerId : List.of("n2", "n3")) { // peers that always agree, so the node elects itself and commits
            node.registerPreVoteHandler(peerId, req -> com.drmq.protocol.PreVoteResponse.newBuilder().setTerm(req.getTerm() - 1).setVoteGranted(true).build());
            node.registerVoteHandler(peerId, req -> com.drmq.protocol.RequestVoteResponse.newBuilder().setTerm(req.getTerm()).setVoteGranted(true).build());
            node.registerAppendHandler(peerId, req -> com.drmq.protocol.AppendEntriesResponse.newBuilder()
                    .setTerm(req.getTerm()).setSuccess(true).setMatchIndex(req.getPrevLogIndex() + req.getEntriesCount()).build());
        }
        node.start();
        long end = System.currentTimeMillis() + 30_000;
        while (!node.isLeader() && System.currentTimeMillis() < end) Thread.sleep(20);
        assertTrue(node.isLeader(), "single node should elect itself");
    }

    @AfterEach
    void stop() throws Exception {
        if (node != null) node.stop();
        if (logManager != null) logManager.close();
    }

    private static List<ProduceBatchRequest.BatchEntry> entries(String... payloads) {
        List<ProduceBatchRequest.BatchEntry> l = new ArrayList<>();
        for (String p : payloads) l.add(ProduceBatchRequest.BatchEntry.newBuilder().setPayload(ByteString.copyFromUtf8(p)).build());
        return l;
    }

    private long stored(String topic) {
        return store.getMessageCount(topic);
    }

    @Test
    void aRetryAfterTheOriginalAppliedIsNotStoredAgain() throws Exception {
        long first = node.proposeBatchAsync("t", entries("a", "b", "c"), 7, 1).get(10, TimeUnit.SECONDS);
        long retry = node.proposeBatchAsync("t", entries("a", "b", "c"), 7, 1).get(10, TimeUnit.SECONDS);
        assertEquals(3, stored("t"), "the retry must not add messages");
        assertEquals(first, retry, "the retry is told where the original landed");
    }

    @Test
    void aRetryWhileTheOriginalIsStillInFlightIsNotStoredAgain() throws Exception {
        CompletableFuture<Long> a = node.proposeBatchAsync("t", entries("x", "y"), 9, 1);
        CompletableFuture<Long> b = node.proposeBatchAsync("t", entries("x", "y"), 9, 1); // sent back to back, before applying
        assertEquals(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS));
        assertEquals(2, stored("t"));
    }

    @Test
    void aResendThatOverlapsStoresOnlyTheNewTail() throws Exception {
        node.proposeBatchAsync("t", entries("a", "b"), 5, 1).get(10, TimeUnit.SECONDS);
        node.proposeBatchAsync("t", entries("b", "c", "d"), 5, 2).get(10, TimeUnit.SECONDS); // b was already stored
        assertEquals(4, stored("t"));
    }

    @Test
    void differentProducersAndPlainWritesAreNotAffected() throws Exception {
        node.proposeBatchAsync("t", entries("a"), 1, 1).get(10, TimeUnit.SECONDS);
        node.proposeBatchAsync("t", entries("a"), 2, 1).get(10, TimeUnit.SECONDS); // same sequence, other producer
        node.proposeBatchAsync("t", entries("a")).get(10, TimeUnit.SECONDS);       // no producer id
        node.proposeBatchAsync("t", entries("a")).get(10, TimeUnit.SECONDS);
        assertEquals(4, stored("t"));
    }

    @Test
    void theNextSequenceAfterARetryIsAccepted() throws Exception {
        node.proposeBatchAsync("t", entries("a"), 3, 1).get(10, TimeUnit.SECONDS);
        node.proposeBatchAsync("t", entries("a"), 3, 1).get(10, TimeUnit.SECONDS); // retry
        node.proposeBatchAsync("t", entries("b"), 3, 2).get(10, TimeUnit.SECONDS);
        assertEquals(2, stored("t"));
    }

    @Test
    void aBatchThatArrivesAheadOfAnEarlierOneIsStoredAndNeitherIsLostOrDoubled() throws Exception {
        // The shape of the bug found under fault injection: sequences 3..4 reach the leader before 1..2 do.
        node.proposeBatchAsync("t", entries("c", "d"), 8, 3).get(10, TimeUnit.SECONDS);
        node.proposeBatchAsync("t", entries("a", "b"), 8, 1).get(10, TimeUnit.SECONDS);
        assertEquals(4, stored("t"), "1..2 must not be mistaken for a duplicate of something at or above 3..4");
        node.proposeBatchAsync("t", entries("c", "d"), 8, 3).get(10, TimeUnit.SECONDS); // now genuine retries
        node.proposeBatchAsync("t", entries("a", "b"), 8, 1).get(10, TimeUnit.SECONDS);
        assertEquals(4, stored("t"));
    }

    private static List<com.drmq.protocol.AtomicBatchTopicSlice> atomic(String a, String b) {
        return List.of(
                com.drmq.protocol.AtomicBatchTopicSlice.newBuilder().setTopic("ta").addEntries(entries(a).get(0)).build(),
                com.drmq.protocol.AtomicBatchTopicSlice.newBuilder().setTopic("tb").addEntries(entries(b).get(0)).build());
    }

    @Test
    void aRetriedAtomicBatchIsNotStoredAgainAndGetsItsOriginalOffsets() throws Exception {
        var first = node.proposeAtomicBatchAsync(atomic("x", "y"), 31, 1).get(10, TimeUnit.SECONDS);
        var retry = node.proposeAtomicBatchAsync(atomic("x", "y"), 31, 1).get(10, TimeUnit.SECONDS);
        assertEquals(1, stored("ta"));
        assertEquals(1, stored("tb"));
        assertEquals(first, retry, "the retry is told the offsets of the original");
        node.proposeAtomicBatchAsync(atomic("z", "w"), 31, 2).get(10, TimeUnit.SECONDS);
        assertEquals(2, stored("ta"), "the next request is stored");
        assertEquals(2, stored("tb"));
    }

    @Test
    void aRetriedAtomicBatchStillInFlightIsNotStoredAgain() throws Exception {
        var a = node.proposeAtomicBatchAsync(atomic("x", "y"), 32, 1);
        var b = node.proposeAtomicBatchAsync(atomic("x", "y"), 32, 1);
        assertEquals(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS));
        assertEquals(1, stored("ta"));
        assertEquals(1, stored("tb"));
    }

    @Test
    void atomicBatchesWithoutAProducerIdAreUnaffected() throws Exception {
        node.proposeAtomicBatchAsync(atomic("x", "y")).get(10, TimeUnit.SECONDS);
        node.proposeAtomicBatchAsync(atomic("x", "y")).get(10, TimeUnit.SECONDS);
        assertEquals(2, stored("ta"));
    }

    private static ProduceBatchRequest.BatchEntry stamped(String payload, long producerId, long sequence) {
        return ProduceBatchRequest.BatchEntry.newBuilder().setPayload(ByteString.copyFromUtf8(payload))
                .setProducerId(producerId).setSequence(sequence).build();
    }

    @Test
    void entriesThatCarryTheirOwnSequenceAreDeduplicatedOneByOne() throws Exception {
        // A consumer's outputs, numbered by the input offsets they came from: not contiguous.
        var req = List.of(stamped("a", 50, 100), stamped("b", 50, 205), stamped("c", 50, 900));
        node.proposeBatchAsync("out", req).get(10, TimeUnit.SECONDS);
        assertEquals(3, stored("out"));
        node.proposeBatchAsync("out", req).get(10, TimeUnit.SECONDS); // the input was redelivered and reprocessed
        assertEquals(3, stored("out"), "the same inputs produce the same outputs once");
    }

    @Test
    void anOverlappingResendOfPerEntryStampsStoresOnlyTheNewEntries() throws Exception {
        node.proposeBatchAsync("out", List.of(stamped("a", 51, 10), stamped("b", 51, 20))).get(10, TimeUnit.SECONDS);
        node.proposeBatchAsync("out", List.of(stamped("b", 51, 20), stamped("c", 51, 30), stamped("a", 51, 10))).get(10, TimeUnit.SECONDS);
        assertEquals(3, stored("out"));
    }

    @Test
    void perEntryStampedRequestsStillInFlightAreNotWrittenTwice() throws Exception {
        var req = List.of(stamped("a", 52, 1), stamped("b", 52, 2));
        var x = node.proposeBatchAsync("out", req);
        var y = node.proposeBatchAsync("out", req); // sent before the first has applied
        assertEquals(x.get(10, TimeUnit.SECONDS), y.get(10, TimeUnit.SECONDS));
        assertEquals(2, stored("out"));
    }

    @Test
    void anEntryWithoutAStampInsideAStampedRequestIsAlwaysWritten() throws Exception {
        var plain = ProduceBatchRequest.BatchEntry.newBuilder().setPayload(ByteString.copyFromUtf8("p")).build();
        node.proposeBatchAsync("out", List.of(stamped("a", 53, 1), plain)).get(10, TimeUnit.SECONDS);
        node.proposeBatchAsync("out", List.of(stamped("a", 53, 1), plain)).get(10, TimeUnit.SECONDS);
        assertEquals(3, stored("out"), "the stamped entry once, the unstamped one each time");
    }

    @Test
    void theSameSequenceForADifferentTopicOrProducerIsNotADuplicate() throws Exception {
        node.proposeBatchAsync("o1", List.of(stamped("a", 54, 7))).get(10, TimeUnit.SECONDS);
        node.proposeBatchAsync("o2", List.of(stamped("a", 54, 7))).get(10, TimeUnit.SECONDS);
        node.proposeBatchAsync("o1", List.of(stamped("a", 55, 7))).get(10, TimeUnit.SECONDS);
        assertEquals(2, stored("o1"));
        assertEquals(1, stored("o2"));
    }
}
