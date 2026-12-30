package com.drmq.broker.raft;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.MessageStore;
import com.drmq.broker.OffsetManager;
import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.*;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** A retry that reaches a broker after it restarted is still recognised. */
class IdempotentProducerRestartTest {

    @TempDir Path dir;

    private static final class Running {
        final LogManager log; final MessageStore store; final RaftNode node;
        Running(LogManager log, MessageStore store, RaftNode node) { this.log = log; this.store = store; this.node = node; }
        void stop() throws Exception { node.stop(); log.close(); }
    }

    private Running boot() throws Exception {
        LogManager log = new LogManager(dir.toString());
        MessageStore store = new MessageStore(log, new BrokerConfig(9092, dir.toString()));
        store.recover(); // as the broker does at start-up
        var p2 = new BrokerConfig.PeerAddress("n2", "localhost", 9093);
        var p3 = new BrokerConfig.PeerAddress("n3", "localhost", 9094);
        RaftNode node = new RaftNode("n1", 9092, List.of(p2, p3), store, new OffsetManager(dir.toString()), dir);
        for (String id : List.of("n2", "n3")) {
            node.registerPreVoteHandler(id, r -> PreVoteResponse.newBuilder().setTerm(r.getTerm() - 1).setVoteGranted(true).build());
            node.registerVoteHandler(id, r -> RequestVoteResponse.newBuilder().setTerm(r.getTerm()).setVoteGranted(true).build());
            node.registerAppendHandler(id, r -> AppendEntriesResponse.newBuilder()
                    .setTerm(r.getTerm()).setSuccess(true).setMatchIndex(r.getPrevLogIndex() + r.getEntriesCount()).build());
        }
        node.start();
        long end = System.currentTimeMillis() + 30_000;
        while (!node.isLeader() && System.currentTimeMillis() < end) Thread.sleep(20);
        assertTrue(node.isLeader());
        return new Running(log, store, node);
    }

    private static List<ProduceBatchRequest.BatchEntry> entries(String... payloads) {
        var l = new java.util.ArrayList<ProduceBatchRequest.BatchEntry>();
        for (String p : payloads) l.add(ProduceBatchRequest.BatchEntry.newBuilder().setPayload(ByteString.copyFromUtf8(p)).build());
        return l;
    }

    @Test
    void aRetryAfterARestartIsNotStoredAgain() throws Exception {
        Running first = boot();
        long original = first.node.proposeBatchAsync("t", entries("a", "b", "c"), 77, 1).get(10, TimeUnit.SECONDS);
        assertEquals(3, first.store.getMessageCount("t"));
        first.stop();

        Running second = boot();
        try {
            long end = System.currentTimeMillis() + 15_000;
            while (second.store.getMessageCount("t") < 3 && System.currentTimeMillis() < end) Thread.sleep(50);
            assertEquals(3, second.store.getMessageCount("t"), "the messages themselves survive the restart");
            long retry = second.node.proposeBatchAsync("t", entries("a", "b", "c"), 77, 1).get(10, TimeUnit.SECONDS);
            assertEquals(3, second.store.getMessageCount("t"), "the retry after the restart must not add messages");
            assertEquals(original, retry);
            second.node.proposeBatchAsync("t", entries("d"), 77, 4).get(10, TimeUnit.SECONDS);
            assertEquals(4, second.store.getMessageCount("t"));
        } finally {
            second.stop();
        }
    }
}
