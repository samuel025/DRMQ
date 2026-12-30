package com.drmq.broker.raft;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The highest sequence number the state machine has applied for each (producer, topic), and the offset it got. Every
 * node updates it as entries apply, so a node that becomes leader already knows which retries are duplicates.
 *
 * <p>Bounded: when it holds more than {@code maxProducers} entries the least recently applied tenth is dropped, so a
 * retry from a producer that has been silent for that long is no longer recognised.
 */
final class ProducerSequenceTable {

    record Key(long producerId, String topic) {}

    static final class Applied {
        final long lastSequence;
        final long lastOffset;
        final long raftIndex;
        Applied(long lastSequence, long lastOffset, long raftIndex) {
            this.lastSequence = lastSequence;
            this.lastOffset = lastOffset;
            this.raftIndex = raftIndex;
        }
    }

    private final Map<Key, Applied> applied = new ConcurrentHashMap<>();
    private final int maxProducers;

    ProducerSequenceTable(int maxProducers) {
        this.maxProducers = maxProducers;
    }

    /** @return the last applied record for this producer and topic, or null */
    Applied get(long producerId, String topic) {
        return applied.get(new Key(producerId, topic));
    }

    /** Record that {@code sequence} was stored at {@code offset}. A sequence at or below the recorded one changes nothing. */
    void recordApplied(long producerId, String topic, long sequence, long offset, long raftIndex) {
        applied.merge(new Key(producerId, topic), new Applied(sequence, offset, raftIndex),
                (old, fresh) -> fresh.lastSequence > old.lastSequence ? fresh : old);
        if (applied.size() > maxProducers) evictOldest();
    }

    private synchronized void evictOldest() {
        if (applied.size() <= maxProducers) return;
        long[] indexes = applied.values().stream().mapToLong(a -> a.raftIndex).sorted().toArray();
        long cutoff = indexes[Math.max(0, indexes.length / 10)];
        applied.values().removeIf(a -> a.raftIndex <= cutoff);
    }

    int size() {
        return applied.size();
    }
}
