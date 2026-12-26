package com.drmq.broker.raft;

import com.drmq.protocol.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class RaftLogTest {

    @TempDir
    Path tempDir;

    private RaftLog raftLog;

    @BeforeEach
    void setUp() throws IOException {
        raftLog = new RaftLog(tempDir, true);
    }

    @Test
    void testAppendAndGet() throws IOException {
        RaftEntry entry1 = RaftEntry.newBuilder().setTerm(1).setIndex(1).build();
        RaftEntry entry2 = RaftEntry.newBuilder().setTerm(1).setIndex(2).build();

        raftLog.append(entry1);
        raftLog.append(entry2);

        assertEquals(2, raftLog.getLastIndex());
        assertEquals(1, raftLog.getLastTerm());

        RaftEntry fetched = raftLog.getEntry(1);
        assertNotNull(fetched);
        assertEquals(1, fetched.getIndex());
    }

    @Test
    void testDiskCompaction() throws IOException {
        for (int i = 1; i <= 10; i++) {
            raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(i).build());
        }

        assertEquals(10, raftLog.getLastIndex());
        assertEquals(1, raftLog.getStartIndex());

        // Compact up to index 5
        raftLog.compact(5);

        assertEquals(6, raftLog.getStartIndex());
        assertEquals(10, raftLog.getLastIndex());
        
        // Assert that old entries are no longer available
        assertNull(raftLog.getEntry(4));
        assertNull(raftLog.getEntry(5));
        
        // Assert that new entries are still available
        assertNotNull(raftLog.getEntry(6));
        assertEquals(6, raftLog.getEntry(6).getIndex());
        assertEquals(10, raftLog.getEntry(10).getIndex());
    }

    @Test
    void testTruncateFrom() throws IOException {
        for (int i = 1; i <= 10; i++) {
            raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(i).build());
        }

        assertEquals(10, raftLog.getLastIndex());

        // Truncate from index 7
        raftLog.truncateFrom(7);

        assertEquals(6, raftLog.getLastIndex());
        assertNull(raftLog.getEntry(7));
        assertNull(raftLog.getEntry(10));

        // Ensure we can append after truncation
        raftLog.append(RaftEntry.newBuilder().setTerm(2).setIndex(7).build());
        assertEquals(7, raftLog.getLastIndex());
        assertEquals(2, raftLog.getLastTerm());
    }

    @Test
    void testCompactAllEntries() throws IOException {
        for (int i = 1; i <= 10; i++) {
            raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(i).build());
        }

        assertEquals(10, raftLog.getLastIndex());

        // Compact up to index 10 (all entries)
        raftLog.compact(10);

        assertEquals(11, raftLog.getStartIndex());
        assertEquals(10, raftLog.getLastIndex());
        
        assertNull(raftLog.getEntry(10));

        // Ensure we can append after full compaction
        raftLog.append(RaftEntry.newBuilder().setTerm(2).setIndex(11).build());
        assertEquals(11, raftLog.getLastIndex());
        assertEquals(2, raftLog.getLastTerm());
    }

    @Test
    void testConcurrentAppendAndCompaction() throws Exception {
        // Pre-fill log
        for (int i = 1; i <= 100; i++) {
            raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(i).build());
        }

        java.util.concurrent.atomic.AtomicBoolean running = new java.util.concurrent.atomic.AtomicBoolean(true);
        java.util.concurrent.atomic.AtomicLong appendCounter = new java.util.concurrent.atomic.AtomicLong(101);
        java.util.concurrent.atomic.AtomicReference<Throwable> errorRef = new java.util.concurrent.atomic.AtomicReference<>();

        // Thread 1: Continuous Appender
        Thread appender = new Thread(() -> {
            while (running.get() && appendCounter.get() <= 200) {
                long idx = appendCounter.getAndIncrement();
                try {
                    raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(idx).build());
                    Thread.sleep(2);
                } catch (Throwable t) {
                    errorRef.set(t);
                    break;
                }
            }
        });

        // Thread 2: Continuous Reader
        Thread reader = new Thread(() -> {
            while (running.get()) {
                long last = raftLog.getLastIndex();
                if (last > raftLog.getStartIndex()) {
                    raftLog.getEntriesFrom(raftLog.getStartIndex(), 10);
                }
                try { Thread.sleep(1); } catch (InterruptedException ignored) {}
            }
        });

        appender.start();
        reader.start();

        // Perform compaction while threads are running
        Thread.sleep(20);
        raftLog.compact(50);
        Thread.sleep(20);
        raftLog.compact(80);

        running.set(false);
        appender.join(2000);
        reader.join(2000);

        assertNull(errorRef.get(), "Concurrent operations threw exception: " + errorRef.get());
        assertTrue(raftLog.getStartIndex() >= 81);
        assertTrue(raftLog.getLastIndex() >= 101);
    }

    @Test
    void testNonMonotonicAppendThrows() throws IOException {
        raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(1).build());
        raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(2).build());

        // Attempting to append an out-of-sequence index must throw IllegalStateException
        assertThrows(IllegalStateException.class, () -> {
            raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(1).build());
        });

        assertThrows(IllegalStateException.class, () -> {
            raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(5).build());
        });

        // Valid sequential index succeeds
        raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(3).build());
        assertEquals(3, raftLog.getLastIndex());
    }

    @Test
    void testRecoverySelfHealsCorruptedTrailingEntries() throws IOException {
        for (int i = 1; i <= 10; i++) {
            raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(i).build());
        }
        assertEquals(10, raftLog.getLastIndex());

        // Append a corrupted entry directly to disk with a backwards index
        java.io.File logFile = tempDir.resolve("raft").resolve("raft.log").toFile();
        byte[] corruptedData = RaftEntry.newBuilder().setTerm(1).setIndex(5).build().toByteArray();
        try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(logFile, "rw")) {
            raf.seek(raf.length());
            raf.writeInt(corruptedData.length);
            raf.write(corruptedData);
        }

        // Re-open RaftLog: recovery should detect non-sequential entry 5 after 10, truncate it, and self-heal
        RaftLog recoveredLog = new RaftLog(tempDir, true);
        assertEquals(10, recoveredLog.getLastIndex());
        assertEquals(1, recoveredLog.getStartIndex());
        assertEquals(10, recoveredLog.size());

        // Able to append next valid index 11 cleanly
        recoveredLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(11).build());
        assertEquals(11, recoveredLog.getLastIndex());
    }

    private void appendRange(int from, int to, long term) throws IOException {
        for (int i = from; i <= to; i++) {
            raftLog.append(RaftEntry.newBuilder().setTerm(term).setIndex(i).build());
        }
    }

    @Test
    void compactionBoundaryTermIsKnownAndSurvivesRestart() throws IOException {
        appendRange(1, 5, 1);
        appendRange(6, 10, 2);

        raftLog.compact(5);
        assertEquals(6, raftLog.getStartIndex());
        assertEquals(1, raftLog.getTermAt(5), "term of the compaction boundary must be retained");

        raftLog.close();
        raftLog = new RaftLog(tempDir, true);
        assertEquals(6, raftLog.getStartIndex());
        assertEquals(1, raftLog.getTermAt(5));
        assertEquals(2, raftLog.getLastTerm());
    }

    @Test
    void fullyCompactedLogKeepsLastTermAcrossRestart() throws IOException {
        appendRange(1, 4, 3);
        raftLog.compact(4);

        assertEquals(4, raftLog.getLastIndex());
        assertEquals(3, raftLog.getLastTerm(), "empty log must report the snapshot's term, not 0");

        raftLog.close();
        raftLog = new RaftLog(tempDir, true);
        assertEquals(4, raftLog.getLastIndex());
        assertEquals(3, raftLog.getLastTerm());
        assertEquals(3, raftLog.getTermAt(4));
    }

    @Test
    void compactingExactlyTheFirstEntryRemovesIt() throws IOException {
        appendRange(1, 3, 1);
        raftLog.compact(1);
        assertEquals(2, raftLog.getStartIndex());
        assertNull(raftLog.getEntry(1));
        assertEquals(2, raftLog.getEntry(2).getIndex());
    }

    @Test
    void installSnapshotBoundaryOnEmptyLog() throws IOException {
        raftLog.installSnapshotBoundary(100, 7);

        assertEquals(101, raftLog.getStartIndex());
        assertEquals(100, raftLog.getLastIndex());
        assertEquals(7, raftLog.getLastTerm());
        assertEquals(7, raftLog.getTermAt(100));

        raftLog.append(RaftEntry.newBuilder().setTerm(8).setIndex(101).build());
        assertEquals(101, raftLog.getEntry(101).getIndex());
        assertEquals(8, raftLog.getLastTerm());
    }

    @Test
    void installSnapshotBoundaryDropsCoveredEntriesButKeepsLaterOnes() throws IOException {
        appendRange(1, 10, 1);
        raftLog.installSnapshotBoundary(6, 1);

        assertEquals(7, raftLog.getStartIndex());
        assertEquals(10, raftLog.getLastIndex());
        assertEquals(7, raftLog.getEntry(7).getIndex());
        assertEquals(1, raftLog.getTermAt(6));
    }

    @Test
    void installSnapshotBoundaryBeyondLogEmptiesIt() throws IOException {
        appendRange(1, 3, 1);
        raftLog.installSnapshotBoundary(50, 4);

        assertEquals(51, raftLog.getStartIndex());
        assertEquals(50, raftLog.getLastIndex());
        assertEquals(4, raftLog.getLastTerm());
        assertEquals(0, raftLog.size());
    }

    /**
     * Probabilistic stress test: compaction runs concurrently with truncate-and-regrow of the tail.
     * After quiescing, the on-disk log (reopened) must match the in-memory view entry for entry.
     */
    @Test
    void compactionRacingWithTruncateAndRegrowKeepsDiskAndMemoryConsistent() throws Exception {
        appendRange(1, 3000, 1);
        java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean(false);
        java.util.concurrent.atomic.AtomicReference<Throwable> failure = new java.util.concurrent.atomic.AtomicReference<>();

        Thread churn = new Thread(() -> {
            try {
                long term = 2;
                while (!stop.get()) {
                    long last = raftLog.getLastIndex();
                    long from = Math.max(raftLog.getStartIndex() + 1, last - 40);
                    raftLog.truncateFrom(from);
                    for (long i = from; i < from + 41; i++) {
                        raftLog.append(RaftEntry.newBuilder().setTerm(term).setIndex(i)
                                .setPayload(com.google.protobuf.ByteString.copyFrom(new byte[2000])).build());
                    }
                    term++;
                }
            } catch (Throwable t) { failure.set(t); }
        });
        churn.start();
        for (int round = 0; round < 60 && failure.get() == null; round++) {
            long upTo = Math.min(raftLog.getLastIndex() - 100, raftLog.getStartIndex() + 25);
            if (upTo > raftLog.getStartIndex()) raftLog.compact(upTo);
        }
        stop.set(true);
        churn.join();
        assertNull(failure.get(), () -> "worker failed: " + failure.get());

        long start = raftLog.getStartIndex();
        long last = raftLog.getLastIndex();
        long[] memTerms = new long[(int) (last - start + 1)];
        for (long i = start; i <= last; i++) memTerms[(int) (i - start)] = raftLog.getTermAt(i);

        raftLog.close();
        raftLog = new RaftLog(tempDir, true);
        assertEquals(start, raftLog.getStartIndex());
        assertEquals(last, raftLog.getLastIndex());
        for (long i = start; i <= last; i++) {
            assertEquals(memTerms[(int) (i - start)], raftLog.getTermAt(i), "term mismatch at index " + i);
            assertEquals(i, raftLog.getEntry(i).getIndex());
        }
    }

    // ===========================
    //  Record checksums / on-disk format
    // ===========================

    private Path logFile() {
        return tempDir.resolve("raft").resolve("raft.log");
    }

    /** Write entries in the pre-checksum format: [int length][payload]. */
    private void writeLegacyLog(int from, int to, long term) throws IOException {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        for (int i = from; i <= to; i++) {
            byte[] data = RaftEntry.newBuilder().setTerm(term).setIndex(i).setTopic("legacy").build().toByteArray();
            out.write(java.nio.ByteBuffer.allocate(4).putInt(data.length).array());
            out.write(data);
        }
        java.nio.file.Files.createDirectories(logFile().getParent());
        java.nio.file.Files.write(logFile(), out.toByteArray());
    }

    private long[] positionsOf(int count) throws IOException {
        // walk the file to find each record's start (works for both formats)
        byte[] bytes = java.nio.file.Files.readAllBytes(logFile());
        java.nio.ByteBuffer b = java.nio.ByteBuffer.wrap(bytes);
        long[] pos = new long[count];
        for (int i = 0; i < count; i++) {
            pos[i] = b.position();
            int header = b.getInt();
            int len = header & ~RaftLog.CRC_FLAG;
            b.position(b.position() + ((header & RaftLog.CRC_FLAG) != 0 ? 4 : 0) + len);
        }
        return pos;
    }

    private void flipByte(long position) throws IOException {
        try (java.nio.channels.FileChannel ch = java.nio.channels.FileChannel.open(logFile(),
                java.nio.file.StandardOpenOption.READ, java.nio.file.StandardOpenOption.WRITE)) {
            java.nio.ByteBuffer one = java.nio.ByteBuffer.allocate(1);
            ch.read(one, position);
            one.flip();
            byte v = (byte) (one.get() ^ 0x40);
            ch.write(java.nio.ByteBuffer.wrap(new byte[]{v}), position);
        }
    }

    @Test
    void newRecordsCarryChecksumsAndSurviveRestart() throws IOException {
        appendRange(1, 5, 1);
        raftLog.close();

        byte[] bytes = java.nio.file.Files.readAllBytes(logFile());
        assertTrue((java.nio.ByteBuffer.wrap(bytes).getInt() & RaftLog.CRC_FLAG) != 0,
                "new records must be written in the checksummed format");

        raftLog = new RaftLog(tempDir, true);
        assertEquals(5, raftLog.getLastIndex());
        assertEquals(3, raftLog.getEntry(3).getIndex());
    }

    @Test
    void legacyLogWithoutChecksumsIsStillReadableAndCanBeExtended() throws IOException {
        raftLog.close();
        writeLegacyLog(1, 4, 2);

        raftLog = new RaftLog(tempDir, true);
        assertEquals(4, raftLog.getLastIndex());
        assertEquals(2, raftLog.getLastTerm());
        assertEquals("legacy", raftLog.getEntry(2).getTopic());

        appendRange(5, 7, 3); // mixed-format file
        assertEquals(7, raftLog.getLastIndex());
        raftLog.close();

        raftLog = new RaftLog(tempDir, true);
        assertEquals(7, raftLog.getLastIndex());
        assertEquals("legacy", raftLog.getEntry(4).getTopic());
        assertEquals(3, raftLog.getEntry(6).getTerm());
    }

    @Test
    void compactionPreservesBothRecordFormats() throws IOException {
        raftLog.close();
        writeLegacyLog(1, 6, 1);
        raftLog = new RaftLog(tempDir, true);
        appendRange(7, 10, 2);

        raftLog.compact(3); // drops legacy entries, keeps remaining legacy + new-format ones
        assertEquals(4, raftLog.getStartIndex());
        raftLog.close();

        raftLog = new RaftLog(tempDir, true);
        assertEquals(4, raftLog.getStartIndex());
        assertEquals(10, raftLog.getLastIndex());
        assertEquals("legacy", raftLog.getEntry(5).getTopic());
        assertEquals(2, raftLog.getEntry(9).getTerm());
    }

    @Test
    void corruptedPayloadByteIsDetectedOnRecoveryAndTheLogIsCutAtThatEntry() throws IOException {
        appendRange(1, 6, 1);
        raftLog.close();
        long[] pos = positionsOf(6);
        flipByte(pos[3] + 8 + 1); // inside entry 4's payload

        raftLog = new RaftLog(tempDir, true);

        assertEquals(3, raftLog.getLastIndex(), "everything from the corrupt entry onwards must be discarded");
        assertNotNull(raftLog.getEntry(3));
        assertNull(raftLog.getEntry(4));
        raftLog.append(RaftEntry.newBuilder().setTerm(2).setIndex(4).build()); // log is usable again
        assertEquals(4, raftLog.getLastIndex());
    }

    @Test
    void corruptionOfALiveLogIsDetectedOnReadInsteadOfReturningBadData() throws IOException {
        appendRange(1, 4, 1);
        long[] pos = positionsOf(4);
        flipByte(pos[1] + 8 + 1); // file is mmap'd shared, so the live mapping sees this

        assertNull(raftLog.getEntry(2), "a record failing its CRC must not be handed out");
        assertNotNull(raftLog.getEntry(1));
        assertNotNull(raftLog.getEntry(3));
        // replication stops before the bad record rather than shipping corrupt data
        assertEquals(1, raftLog.getEntriesFrom(1).size());
    }

    @Test
    void tornLastWriteIsDiscardedOnRecovery() throws IOException {
        appendRange(1, 3, 1);
        raftLog.close();
        long[] pos = positionsOf(3);
        // chop the file in the middle of the last record's payload
        try (java.nio.channels.FileChannel ch = java.nio.channels.FileChannel.open(logFile(),
                java.nio.file.StandardOpenOption.WRITE)) {
            ch.truncate(pos[2] + 8 + 2);
        }

        raftLog = new RaftLog(tempDir, true);
        assertEquals(2, raftLog.getLastIndex());
    }

    @Test
    void entryAtTheMaximumClientPayloadSurvivesRestart() throws IOException {
        byte[] big = new byte[10 * 1024 * 1024]; // the largest payload the broker accepts from a client
        raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(1).build());
        raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(2)
                .setPayload(com.google.protobuf.ByteString.copyFrom(big)).build());
        raftLog.append(RaftEntry.newBuilder().setTerm(1).setIndex(3).build());
        raftLog.close();

        raftLog = new RaftLog(tempDir, true);
        assertEquals(3, raftLog.getLastIndex(),
                "an entry that was acknowledged must not be treated as corruption on recovery");
        assertEquals(big.length, raftLog.getEntry(2).getPayload().size());
    }
}
