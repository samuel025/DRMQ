package com.drmq.broker.raft;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.MessageStore;
import com.drmq.broker.OffsetManager;
import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.ProduceBatchRequest;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class StopWhileApplyingTest {

    @TempDir Path tempDir;

    static class BlockingStore extends MessageStore {
        final CountDownLatch writing = new CountDownLatch(1);
        final AtomicBoolean interrupted = new AtomicBoolean();

        BlockingStore(LogManager logManager, BrokerConfig config) {
            super(logManager, config);
        }

        @Override
        public long appendBatch(String topic, List<ProduceBatchRequest.BatchEntry> entries, long raftIndex, long predefinedBaseOffset) {
            if (topic.equals("blocked")) {
                writing.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException e) {
                    interrupted.set(true);
                    throw new RuntimeException("write interrupted", e);
                }
            }
            return super.appendBatch(topic, entries, raftIndex, predefinedBaseOffset);
        }
    }

    @Test
    void stoppingTheNodeWhileAWriteIsInProgressDoesNotExitTheProcess() throws Exception {
        String testMode = System.clearProperty("drmq.test.mode");
        try {
            run();
        } finally {
            if (testMode != null) System.setProperty("drmq.test.mode", testMode);
        }
    }

    private void run() throws Exception {
        LogManager logManager = new LogManager(tempDir.toString());
        BlockingStore store = new BlockingStore(logManager, new BrokerConfig(9092, tempDir.toString()));
        var peer2 = new BrokerConfig.PeerAddress("n2", "localhost", 9093);
        var peer3 = new BrokerConfig.PeerAddress("n3", "localhost", 9094);
        RaftNode node = new RaftNode("n1", 9092, List.of(peer2, peer3), store, new OffsetManager(tempDir.toString()), tempDir);
        for (String peerId : List.of("n2", "n3")) {
            node.registerPreVoteHandler(peerId, req -> com.drmq.protocol.PreVoteResponse.newBuilder().setTerm(req.getTerm() - 1).setVoteGranted(true).build());
            node.registerVoteHandler(peerId, req -> com.drmq.protocol.RequestVoteResponse.newBuilder().setTerm(req.getTerm()).setVoteGranted(true).build());
            node.registerAppendHandler(peerId, req -> com.drmq.protocol.AppendEntriesResponse.newBuilder()
                    .setTerm(req.getTerm()).setSuccess(true).setMatchIndex(req.getPrevLogIndex() + req.getEntriesCount()).build());
        }
        node.start();
        long end = System.currentTimeMillis() + 30_000;
        while (!node.isLeader() && System.currentTimeMillis() < end) Thread.sleep(20);
        assertTrue(node.isLeader());

        node.proposeBatchAsync("blocked", List.of(ProduceBatchRequest.BatchEntry.newBuilder().setPayload(ByteString.copyFromUtf8("x")).build()));
        assertTrue(store.writing.await(10, TimeUnit.SECONDS), "the write never started");

        node.stop();

        assertTrue(store.interrupted.get(), "stop should have interrupted the write");
        logManager.close();
    }
}
