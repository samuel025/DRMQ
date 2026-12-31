package com.drmq.broker.raft;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.MessageStore;
import com.drmq.broker.OffsetManager;
import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A message applied long ago, followed by enough other entries (consumer offset commits) that Raft compacts the
 * entry out of its log, must still be there after a restart, and the node must be able to resume applying.
 */
class RaftRestartRecoveryTest {

    @TempDir
    Path dir;

    private static boolean await(BooleanSupplier c, long ms) throws InterruptedException {
        long end = System.currentTimeMillis() + ms;
        while (System.currentTimeMillis() < end) {
            if (c.getAsBoolean()) return true;
            Thread.sleep(25);
        }
        return c.getAsBoolean();
    }

    private void runScenario(boolean cleanStop) throws Exception {
        LogManager lm = new LogManager(dir.toString());
        MessageStore ms = new MessageStore(lm, new BrokerConfig(9092, dir.toString()));
        OffsetManager om = new OffsetManager(dir.toString());
        RaftNode node = new RaftNode("n1", 9092, List.of(new BrokerConfig.PeerAddress("n2", "localhost", 9093)), ms, om, dir, 10L, true);

        var req = AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("n2").setPrevLogIndex(0).setPrevLogTerm(0);
        req.addEntries(RaftEntry.newBuilder().setIndex(1).setTerm(1).setTopic("t")
                .setPayload(com.google.protobuf.ByteString.copyFromUtf8("m")).setCommandType(RaftCommandType.MESSAGE).setBaseOffset(0));
        for (int i = 2; i <= 200; i++) {
            req.addEntries(RaftEntry.newBuilder().setIndex(i).setTerm(1).setTopic("t")
                    .setCommandType(RaftCommandType.OFFSET_COMMIT).setConsumerGroup("g").setOffsetValue(i));
        }
        node.handleAppendEntries(req.setLeaderCommit(200).build());
        assertTrue(await(() -> node.getLastApplied() == 200, 10_000));
        assertTrue(await(() -> node.getRaftLog().getStartIndex() > 2, 10_000), "log should have compacted past index 1");
        assertTrue(await(() -> ms.getFlushCheckpoint() >= 150, 10_000), "checkpoint should follow compaction");

        if (cleanStop) {
            node.stop();
        }
        om.close();
        lm.close();

        LogManager lm2 = new LogManager(dir.toString());
        MessageStore ms2 = new MessageStore(lm2, new BrokerConfig(9092, dir.toString()));
        ms2.recover();
        OffsetManager om2 = new OffsetManager(dir.toString());
        RaftNode node2 = new RaftNode("n1", 9092, List.of(new BrokerConfig.PeerAddress("n2", "localhost", 9093)), ms2, om2, dir, 10L, true);
        try {
            assertEquals(1, ms2.getMessageCount("t"), "the message was lost on restart");
            long resume = node2.getLastApplied();
            assertTrue(node2.getRaftLog().getStartIndex() <= resume + 1,
                    "node resumes at " + resume + " but its log starts at " + node2.getRaftLog().getStartIndex()
                            + ": the entries it needs were compacted away");
            assertTrue(resume >= node2.getRaftLog().getStartIndex() - 1);
            assertEquals(om2.fetch("g", "t"), 200, "offset commits must be durable through the checkpoint");
        } finally {
            node2.stop();
            om2.close();
            lm2.close();
        }
    }

    @Test
    void messageSurvivesRestartAfterCompactionPastIt_cleanStop() throws Exception {
        runScenario(true);
    }

    @Test
    void messageSurvivesRestartAfterCompactionPastIt_crash() throws Exception {
        runScenario(false);
    }
}
