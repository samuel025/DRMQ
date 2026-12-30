package com.drmq.broker.raft;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Which sequence numbers the state machine has applied for each (producer, topic), and the offset each one got.
 * Every node updates it as entries apply, so a node that becomes leader already knows which retries are duplicates.
 *
 * <p>It remembers exact sequence numbers, not just the highest one. Batches from one producer can reach the leader out
 * of order after a dropped connection, and "everything at or below the highest is a duplicate" would then discard a
 * batch that was never stored.
 *
 * <p>Bounded: each producer keeps its most recent {@code WINDOW} sequences, and when more than {@code maxProducers}
 * producers are tracked the least recently applied tenth are dropped.
 */
final class ProducerSequenceTable {

    static final int WINDOW = 8192;

    record Key(long producerId, String topic) {}

    private static final class State {
        final TreeMap<Long, Long> offsetBySequence = new TreeMap<>();
        long lastRaftIndex;
    }

    private final Map<Key, State> producers = new ConcurrentHashMap<>();
    private final int maxProducers;

    ProducerSequenceTable(int maxProducers) {
        this.maxProducers = maxProducers;
    }

    /** @return the offset this sequence was stored at, or -1 if the table has no record of it */
    long offsetOf(long producerId, String topic, long sequence) {
        State st = producers.get(new Key(producerId, topic));
        if (st == null) return -1;
        synchronized (st) {
            Long off = st.offsetBySequence.get(sequence);
            return off == null ? -1 : off;
        }
    }

    void recordApplied(long producerId, String topic, long sequence, long offset, long raftIndex) {
        State st = producers.computeIfAbsent(new Key(producerId, topic), k -> new State());
        synchronized (st) {
            st.offsetBySequence.put(sequence, offset);
            st.lastRaftIndex = raftIndex;
            while (st.offsetBySequence.size() > WINDOW) st.offsetBySequence.pollFirstEntry();
        }
        if (producers.size() > maxProducers) evictOldest();
    }

    private synchronized void evictOldest() {
        if (producers.size() <= maxProducers) return;
        long[] indexes = producers.values().stream().mapToLong(s -> s.lastRaftIndex).sorted().toArray();
        long cutoff = indexes[Math.max(0, indexes.length / 10)];
        producers.values().removeIf(s -> s.lastRaftIndex <= cutoff);
    }

    int size() {
        return producers.size();
    }
}
