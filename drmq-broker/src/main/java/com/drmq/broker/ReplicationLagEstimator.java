package com.drmq.broker;

import com.drmq.protocol.ProduceBatchRequest;
import com.drmq.protocol.RaftCommandType;
import com.drmq.protocol.RaftEntry;

import java.util.function.LongFunction;

/**
 * How many messages a follower is behind, for the dashboard. A short lag is counted exactly; a long one is estimated from
 * a handful of entries, because counting the messages in thousands of entries means reading and parsing every one of them
 * each second, on a thread that shares the Raft log's lock with replication, precisely when a follower is already behind.
 */
final class ReplicationLagEstimator {

    static final long EXACT_UP_TO_ENTRIES = 32;
    static final int SAMPLES = 16;

    private ReplicationLagEstimator() {}

    /** Messages in the entries (fromExclusive, toInclusive]. */
    static long messageLag(long fromExclusive, long toInclusive, LongFunction<RaftEntry> reader) {
        long span = toInclusive - fromExclusive;
        if (span <= 0) return 0;
        if (span <= EXACT_UP_TO_ENTRIES) {
            long total = 0;
            for (long idx = fromExclusive + 1; idx <= toInclusive; idx++) total += messagesIn(reader.apply(idx));
            return total;
        }
        long sampled = 0;
        for (int s = 0; s < SAMPLES; s++) {
            // evenly spread over the span, always including the newest entry
            long idx = toInclusive - (span - 1) * (SAMPLES - 1 - s) / (SAMPLES - 1) ;
            idx = Math.max(fromExclusive + 1, Math.min(toInclusive, idx));
            sampled += messagesIn(reader.apply(idx));
        }
        return Math.round((double) sampled / SAMPLES * span);
    }

    static long messagesIn(RaftEntry entry) {
        if (entry == null) return 0;
        if (entry.getCommandType() == RaftCommandType.BATCH_MESSAGE) {
            try {
                return ProduceBatchRequest.parseFrom(entry.getPayload()).getEntriesCount();
            } catch (Exception e) {
                return 1;
            }
        }
        return entry.getCommandType() == RaftCommandType.MESSAGE ? 1 : 0;
    }
}
