package com.drmq.broker;

import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.ProduceBatchRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class CheckpointRecoveryTest {

    @TempDir
    Path dir;

    private LogManager logManager;

    @AfterEach
    void tearDown() throws IOException {
        if (logManager != null) logManager.close();
    }

    private MessageStore open() throws IOException {
        if (logManager != null) logManager.close();
        logManager = new LogManager(dir.toString());
        return new MessageStore(logManager, new BrokerConfig(9092, dir.toString()));
    }

    private static void append(MessageStore store, String topic, long raftIndex, long offset) {
        store.appendBatch(topic, List.of(ProduceBatchRequest.BatchEntry.newBuilder()
                .setPayload(com.google.protobuf.ByteString.copyFromUtf8("m" + raftIndex)).build()), raftIndex, offset);
    }

    @Test
    void anOrdinaryEntryAtTheHighestIndexSurvivesARestart() throws IOException {
        MessageStore store = open();
        append(store, "t", 1, 0);
        append(store, "t", 2, 1);

        store = open();
        store.recover();

        // It used to be truncated as a "partial atomic batch" and replayed from a Raft log that may no longer hold it.
        assertEquals(2, store.getMessageCount("t"));
        assertEquals(2, store.getLastAppliedRaftIndex());
    }

    @Test
    void recordsPastTheFlushCheckpointAreDroppedForReplay() throws IOException {
        MessageStore store = open();
        append(store, "a", 1, 0);
        append(store, "b", 2, 1);
        store.flushAndCheckpoint(2);
        append(store, "a", 3, 2);
        append(store, "b", 4, 3);

        store = open();
        store.recover();

        assertEquals(1, store.getMessageCount("a"), "index 3 was past the checkpoint");
        assertEquals(1, store.getMessageCount("b"), "index 4 was past the checkpoint");
        assertEquals(2, store.getLastAppliedRaftIndex());
        assertEquals(2, store.getFlushCheckpoint());

        // Raft replays 3 and 4 with their original offsets; the store must accept them again.
        append(store, "a", 3, 2);
        append(store, "b", 4, 3);
        assertEquals(2, store.getMessageCount("a"));
        assertEquals(4, store.getCurrentOffset());
    }

    @Test
    void withoutACheckpointNothingIsDropped() throws IOException {
        MessageStore store = open();
        append(store, "a", 1, 0);
        append(store, "a", 2, 1);
        assertEquals(-1, store.getFlushCheckpoint());

        store = open();
        store.recover();
        assertEquals(2, store.getMessageCount("a"));
    }

    @Test
    void theCheckpointOnlyMovesForward() throws IOException {
        MessageStore store = open();
        append(store, "a", 5, 0);
        store.flushAndCheckpoint(5);
        store.flushAndCheckpoint(3);
        assertEquals(5, store.getFlushCheckpoint());
    }

    @Test
    void reloadAfterASnapshotInstallDoesNotApplyAnOlderCheckpoint() throws IOException {
        MessageStore store = open();
        append(store, "a", 1, 0);
        store.flushAndCheckpoint(1);
        append(store, "a", 2, 1); // stands in for files that arrived with an installed snapshot

        store.reload();

        assertEquals(2, store.getMessageCount("a"), "reload must not discard the installed data");
    }
}
