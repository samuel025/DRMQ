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
    void aWriteThatArrivesAheadOfAnEarlierOneIsRejectedNotStored() throws Exception {
        node.proposeBatchAsync("t", entries("a"), 4, 1).get(10, TimeUnit.SECONDS);
        var ahead = node.proposeBatchAsync("t", entries("c"), 4, 3); // sequence 2 has not arrived
        var ex = assertThrows(java.util.concurrent.ExecutionException.class, () -> ahead.get(10, TimeUnit.SECONDS));
        assertTrue(ex.getMessage().contains("OUT_OF_ORDER_SEQUENCE"), ex.getMessage());
        // now the missing one arrives, then the one that was rejected is resent: nothing is lost or doubled
        node.proposeBatchAsync("t", entries("b"), 4, 2).get(10, TimeUnit.SECONDS);
        node.proposeBatchAsync("t", entries("c"), 4, 3).get(10, TimeUnit.SECONDS);
        assertEquals(3, stored("t"));
    }
}
