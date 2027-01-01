package com.drmq.broker.raft;

import java.io.*;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

public final class ProducerSequenceTable {

    static final int WINDOW = 8192;

    record Key(long producerId, String topic) {}

    private static final class State {
        final TreeMap<Long, Long> offsetBySequence = new TreeMap<>();
        long lastRaftIndex;
    }

    private final Map<Key, State> producers = new ConcurrentHashMap<>();
    private final int maxProducers;
    private final java.util.concurrent.atomic.AtomicLong version = new java.util.concurrent.atomic.AtomicLong();

    static final int PERSISTED_WINDOW = 2048;
    private static final int MAGIC = 0x44505351;

    public ProducerSequenceTable(int maxProducers) {
        this.maxProducers = maxProducers;
    }

    public boolean contains(long producerId, String topic) {
        return producers.containsKey(new Key(producerId, topic));
    }

    public long offsetOf(long producerId, String topic, long sequence) {
        State st = producers.get(new Key(producerId, topic));
        if (st == null) return -1;
        synchronized (st) {
            Long off = st.offsetBySequence.get(sequence);
            return off == null ? -1 : off;
        }
    }

    public void recordApplied(long producerId, String topic, long sequence, long offset, long raftIndex) {
        State st = producers.computeIfAbsent(new Key(producerId, topic), k -> new State());
        synchronized (st) {
            st.offsetBySequence.put(sequence, offset);
            st.lastRaftIndex = raftIndex;
            while (st.offsetBySequence.size() > WINDOW) st.offsetBySequence.pollFirstEntry();
        }
        version.incrementAndGet();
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

    long version() {
        return version.get();
    }

    void writeTo(OutputStream raw) throws IOException {
        DataOutputStream out = new DataOutputStream(new BufferedOutputStream(raw));
        out.writeInt(MAGIC);
        var snapshot = new java.util.ArrayList<>(producers.entrySet());
        out.writeInt(snapshot.size());
        for (var e : snapshot) {
            State st = e.getValue();
            java.util.List<Map.Entry<Long, Long>> pairs;
            long lastIndex;
            synchronized (st) {
                var all = new java.util.ArrayList<>(st.offsetBySequence.entrySet());
                pairs = all.subList(Math.max(0, all.size() - PERSISTED_WINDOW), all.size());
                pairs = new java.util.ArrayList<>(pairs);
                lastIndex = st.lastRaftIndex;
            }
            out.writeLong(e.getKey().producerId());
            out.writeUTF(e.getKey().topic());
            out.writeLong(lastIndex);
            out.writeInt(pairs.size());
            long prevSeq = 0, prevOff = 0;
            for (var p : pairs) {
                writeVarLong(out, p.getKey() - prevSeq);
                writeVarLong(out, zigzag(p.getValue() - prevOff));
                prevSeq = p.getKey();
                prevOff = p.getValue();
            }
        }
        out.flush();
    }

    void readFrom(InputStream raw) throws IOException {
        DataInputStream in = new DataInputStream(new BufferedInputStream(raw));
        if (in.readInt() != MAGIC) throw new IOException("not a producer sequence file");
        int count = in.readInt();
        Map<Key, State> loaded = new java.util.HashMap<>();
        for (int i = 0; i < count; i++) {
            long pid = in.readLong();
            String topic = in.readUTF();
            State st = new State();
            st.lastRaftIndex = in.readLong();
            int n = in.readInt();
            long seq = 0, off = 0;
            for (int j = 0; j < n; j++) {
                seq += readVarLong(in);
                off += unzigzag(readVarLong(in));
                st.offsetBySequence.put(seq, off);
            }
            loaded.put(new Key(pid, topic), st);
        }
        producers.clear();
        producers.putAll(loaded);
        version.incrementAndGet();
    }

    private static long zigzag(long v) { return (v << 1) ^ (v >> 63); }
    private static long unzigzag(long v) { return (v >>> 1) ^ -(v & 1); }

    private static void writeVarLong(DataOutputStream out, long v) throws IOException {
        while ((v & ~0x7FL) != 0) { out.writeByte((int) ((v & 0x7F) | 0x80)); v >>>= 7; }
        out.writeByte((int) v);
    }

    private static long readVarLong(DataInputStream in) throws IOException {
        long result = 0; int shift = 0;
        while (true) {
            int b = in.readUnsignedByte();
            result |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) return result;
            shift += 7;
            if (shift > 63) throw new IOException("corrupt varint");
        }
    }
}
