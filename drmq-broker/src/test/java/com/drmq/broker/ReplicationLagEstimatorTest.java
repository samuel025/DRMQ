package com.drmq.broker;

import com.drmq.protocol.ProduceBatchRequest;
import com.drmq.protocol.RaftCommandType;
import com.drmq.protocol.RaftEntry;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationLagEstimatorTest {

    private static RaftEntry batchOf(int messages) {
        ProduceBatchRequest.Builder b = ProduceBatchRequest.newBuilder().setTopic("t");
        for (int i = 0; i < messages; i++) b.addEntries(ProduceBatchRequest.BatchEntry.newBuilder().setPayload(ByteString.copyFrom(new byte[16])));
        return RaftEntry.newBuilder().setCommandType(RaftCommandType.BATCH_MESSAGE).setPayload(b.build().toByteString()).build();
    }

    @Test
    void aShortLagIsCountedExactlyEvenWhenEntriesDiffer() {
        LongFunction<RaftEntry> reader = idx -> batchOf((int) idx); // entry i holds i messages
        assertEquals(4 + 5 + 6, ReplicationLagEstimator.messageLag(3, 6, reader));
        assertEquals(0, ReplicationLagEstimator.messageLag(6, 6, reader));
        assertEquals(0, ReplicationLagEstimator.messageLag(9, 6, reader));
    }

    @Test
    void aLongLagOfUniformBatchesIsExactAndReadsOnlyAHandfulOfEntries() {
        AtomicInteger reads = new AtomicInteger();
        LongFunction<RaftEntry> reader = idx -> { reads.incrementAndGet(); return batchOf(60); };
        assertEquals(5000L * 60, ReplicationLagEstimator.messageLag(100, 5100, reader));
        assertTrue(reads.get() <= ReplicationLagEstimator.SAMPLES, "read " + reads.get() + " entries for a 5000-entry lag");
    }

    @Test
    void aLongLagOfMixedEntriesIsCloseToTheTruth() {
        // every 4th entry is a small batch of 5 messages, the rest hold 60; non-data entries (e.g. no-ops) count zero
        LongFunction<RaftEntry> reader = idx -> idx % 10 == 0
                ? RaftEntry.newBuilder().setCommandType(RaftCommandType.NOOP).build()
                : batchOf(idx % 4 == 0 ? 5 : 60);
        long truth = 0;
        for (long i = 1001; i <= 3000; i++) truth += ReplicationLagEstimator.messagesIn(reader.apply(i));
        long estimate = ReplicationLagEstimator.messageLag(1000, 3000, reader);
        assertTrue(Math.abs(estimate - truth) <= truth * 0.25, "estimate " + estimate + " vs truth " + truth);
    }

    @Test
    void missingEntriesAndSingleMessagesAreHandled() {
        assertEquals(0, ReplicationLagEstimator.messagesIn(null));
        assertEquals(1, ReplicationLagEstimator.messagesIn(RaftEntry.newBuilder().setCommandType(RaftCommandType.MESSAGE).build()));
        assertEquals(1, ReplicationLagEstimator.messagesIn(RaftEntry.newBuilder().setCommandType(RaftCommandType.BATCH_MESSAGE).setPayload(ByteString.copyFrom(new byte[]{(byte) 0xff, 1, 2})).build()), "an unparseable batch counts as one");
    }
}
