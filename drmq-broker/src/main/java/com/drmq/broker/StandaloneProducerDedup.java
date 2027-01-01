package com.drmq.broker;

import com.drmq.broker.raft.ProducerSequenceTable;
import com.drmq.protocol.AtomicBatchTopicSlice;
import com.drmq.protocol.ProduceBatchRequest;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.locks.ReentrantLock;

final class StandaloneProducerDedup {

    private static final int STRIPES = 256;
    private static final int MAX_TRACKED_PRODUCERS = 100_000;

    private final MessageStore store;
    private final ProducerSequenceTable table = new ProducerSequenceTable(MAX_TRACKED_PRODUCERS);
    private final ReentrantLock[] locks = new ReentrantLock[STRIPES];

    StandaloneProducerDedup(MessageStore store) {
        this.store = store;
        for (int i = 0; i < STRIPES; i++) locks[i] = new ReentrantLock();
        store.trackProducerStamps(table);
    }

    boolean isStored(long producerId, String topic, long sequence) {
        return table.offsetOf(producerId, topic, sequence) >= 0;
    }

    boolean knows(long producerId, String topic) {
        return table.contains(producerId, topic);
    }

    private static int stripe(long producerId) {
        return (int) Math.floorMod(producerId ^ (producerId >>> 32), (long) STRIPES);
    }

    long append(String topic, com.google.protobuf.ByteString payload, String key, long timestamp, long producerId, long sequence) {
        if (producerId == 0) {
            return store.append(topic, payload, key, timestamp, -1);
        }
        ReentrantLock lock = locks[stripe(producerId)];
        lock.lock();
        try {
            long stored = table.offsetOf(producerId, topic, sequence);
            if (stored >= 0) return stored;
            long offset = store.append(topic, payload, key, timestamp, -1, -1L, producerId, sequence);
            table.recordApplied(producerId, topic, sequence, offset, offset);
            return offset;
        } finally {
            lock.unlock();
        }
    }

    long appendBatch(String topic, List<ProduceBatchRequest.BatchEntry> entries, long producerId, long firstSequence) {
        List<ProduceBatchRequest.BatchEntry> stamped = new ArrayList<>(entries.size());
        TreeSet<Integer> needed = new TreeSet<>();
        for (int i = 0; i < entries.size(); i++) {
            var e = entries.get(i);
            if (e.getProducerId() == 0 && producerId != 0) {
                e = e.toBuilder().setProducerId(producerId).setSequence(firstSequence + i).build();
            }
            if (e.getProducerId() != 0) needed.add(stripe(e.getProducerId()));
            stamped.add(e);
        }
        if (needed.isEmpty()) {
            return store.appendBatch(topic, entries, -1);
        }

        List<ReentrantLock> held = new ArrayList<>();
        try {
            for (int s : needed) {
                locks[s].lock();
                held.add(locks[s]);
            }
            List<ProduceBatchRequest.BatchEntry> fresh = new ArrayList<>();
            long firstStored = -1;
            for (var e : stamped) {
                if (e.getProducerId() != 0) {
                    long stored = table.offsetOf(e.getProducerId(), topic, e.getSequence());
                    if (stored >= 0) {
                        if (firstStored < 0) firstStored = stored;
                        continue;
                    }
                }
                fresh.add(e);
            }
            if (fresh.isEmpty()) return Math.max(0, firstStored);

            long base = store.appendBatch(topic, fresh, -1);
            for (int i = 0; i < fresh.size(); i++) {
                var e = fresh.get(i);
                if (e.getProducerId() != 0) {
                    table.recordApplied(e.getProducerId(), topic, e.getSequence(), base + i, base + i);
                }
            }
            return firstStored >= 0 ? firstStored : base;
        } finally {
            for (int i = held.size() - 1; i >= 0; i--) held.get(i).unlock();
        }
    }

    Map<String, Long> appendAtomicBatch(List<AtomicBatchTopicSlice> slices, long producerId, long sequence) {
        if (producerId == 0) {
            return store.appendAtomicBatch(slices, -1);
        }
        ReentrantLock lock = locks[stripe(producerId)];
        lock.lock();
        try {
            Map<String, Long> stored = new LinkedHashMap<>();
            for (AtomicBatchTopicSlice slice : slices) {
                long off = table.offsetOf(producerId, slice.getTopic(), sequence);
                if (off < 0) {
                    stored = null;
                    break;
                }
                stored.put(slice.getTopic(), off);
            }
            if (stored != null) return stored;

            List<AtomicBatchTopicSlice> stamped = new ArrayList<>(slices.size());
            for (AtomicBatchTopicSlice slice : slices) {
                var b = slice.toBuilder();
                if (b.getEntriesCount() > 0) {
                    b.setEntries(0, b.getEntries(0).toBuilder().setProducerId(producerId).setSequence(sequence));
                }
                stamped.add(b.build());
            }
            Map<String, Long> offsets = store.appendAtomicBatch(stamped, -1);
            for (AtomicBatchTopicSlice slice : stamped) {
                Long base = offsets.get(slice.getTopic());
                if (base != null) {
                    table.recordApplied(producerId, slice.getTopic(), sequence, base, base);
                }
            }
            return offsets;
        } finally {
            lock.unlock();
        }
    }
}
