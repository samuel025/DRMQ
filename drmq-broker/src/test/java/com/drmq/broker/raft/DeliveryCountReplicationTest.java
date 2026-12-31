package com.drmq.broker.raft;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.MessageStore;
import com.drmq.broker.OffsetManager;
import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.AppendEntriesRequest;
import com.drmq.protocol.RaftCommandType;
import com.drmq.protocol.RaftEntry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeliveryCountReplicationTest {

    @TempDir
    Path dir;

    private LogManager logManager;
    private RaftNode follower;

    @BeforeEach
    void open() throws IOException {
        logManager = new LogManager(dir.toString());
        MessageStore store = new MessageStore(logManager, new BrokerConfig(9092, dir.toString()));
        follower = new RaftNode("n1", 9092, List.of(new BrokerConfig.PeerAddress("n2", "localhost", 9093)),
                store, new OffsetManager(dir.toString()), dir);
    }

    @AfterEach
    void close() throws IOException {
        follower.stop();
        logManager.close();
    }

    private static RaftEntry count(long index, String group, String topic, long offset, long attempts) {
        return RaftEntry.newBuilder().setIndex(index).setTerm(1).setTopic(topic).setCommandType(RaftCommandType.DELIVERY_COUNT)
                .setConsumerGroup(group).setOffsetValue(offset).setDeliveryCount(attempts).build();
    }

    private static RaftEntry commit(long index, String group, String topic, long offset) {
        return RaftEntry.newBuilder().setIndex(index).setTerm(1).setTopic(topic).setCommandType(RaftCommandType.OFFSET_COMMIT)
                .setConsumerGroup(group).setOffsetValue(offset).build();
    }

    private void replicate(long leaderCommit, RaftEntry... entries) throws InterruptedException {
        AppendEntriesRequest.Builder req = AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("n2")
                .setPrevLogIndex(follower.getRaftLog().getLastIndex()).setPrevLogTerm(follower.getRaftLog().getLastTerm())
                .setLeaderCommit(leaderCommit);
        for (RaftEntry e : entries) req.addEntries(e);
        assertTrue(follower.handleAppendEntries(req.build()).getSuccess());
        await(() -> follower.getLastApplied() >= leaderCommit);
    }

    private void awaitCounts(Map<Long, Integer> expected) throws InterruptedException {
        await(() -> expected.equals(follower.getDeliveryCounts("g", "t")));
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long end = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < end && !condition.getAsBoolean()) Thread.sleep(25);
        assertTrue(condition.getAsBoolean());
    }

    @Test
    void aFollowerLearnsTheDeliveryCountsThroughTheLog() throws Exception {
        replicate(2, count(1, "g", "t", 5, 3), count(2, "g", "t", 7, 2));

        awaitCounts(Map.of(5L, 3, 7L, 2));
        assertEquals(Map.of(), follower.getDeliveryCounts("other", "t"));
    }

    @Test
    void aLaterCountForTheSameOffsetReplacesTheEarlierOne() throws Exception {
        replicate(2, count(1, "g", "t", 5, 1), count(2, "g", "t", 5, 2));

        awaitCounts(Map.of(5L, 2));
    }

    @Test
    void countsBelowTheCommittedOffsetAreDropped() throws Exception {
        replicate(3, count(1, "g", "t", 5, 3), count(2, "g", "t", 7, 2), commit(3, "g", "t", 6));

        awaitCounts(Map.of(7L, 2));
    }
}
