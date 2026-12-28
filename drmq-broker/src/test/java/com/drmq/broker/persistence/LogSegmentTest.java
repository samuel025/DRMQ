package com.drmq.broker.persistence;

import com.drmq.protocol.StoredMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class LogSegmentTest {

    @TempDir
    Path dir;

    private static StoredMessage msg(long offset, String payload) {
        return StoredMessage.newBuilder().setOffset(offset).setTopic("t")
                .setPayload(com.google.protobuf.ByteString.copyFromUtf8(payload)).build();
    }

    private Path segmentPath() {
        return dir.resolve("00000000000000000000.log");
    }

    /** Append a record in the pre-checksum format: [int length][bytes]. */
    private void appendLegacy(StoredMessage m) throws IOException {
        byte[] b = m.toByteArray();
        ByteBuffer buf = ByteBuffer.allocate(4 + b.length);
        buf.putInt(b.length).put(b);
        Files.write(segmentPath(), buf.array(), java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
    }

    @Test
    void recordsRoundTripAndChainByNextPosition() throws IOException {
        try (LogSegment seg = new LogSegment(segmentPath(), false)) {
            long p0 = seg.append(msg(0, "a"));
            List<Long> batch = seg.appendBatch(List.of(msg(1, "bb"), msg(2, "ccc")));

            var r0 = seg.readRecord(p0);
            assertEquals("a", r0.message().getPayload().toStringUtf8());
            assertEquals(batch.get(0), r0.nextPosition());
            var r1 = seg.readRecord(batch.get(0));
            assertEquals(batch.get(1), r1.nextPosition());
            assertEquals(seg.getSize(), seg.readRecord(batch.get(1)).nextPosition());
        }
    }

    @Test
    void legacyRecordsAreStillReadableAndCanBeMixedWithNewOnes() throws IOException {
        appendLegacy(msg(0, "old-1"));
        appendLegacy(msg(1, "old-2"));
        try (LogSegment seg = new LogSegment(segmentPath(), false)) {
            seg.append(msg(2, "new"));

            long pos = 0;
            StringBuilder seen = new StringBuilder();
            while (pos < seg.getSize()) {
                var r = seg.readRecord(pos);
                seen.append(r.message().getPayload().toStringUtf8()).append(',');
                pos = r.nextPosition();
            }
            assertEquals("old-1,old-2,new,", seen.toString());
        }
    }

    @Test
    void aShortLegacyRecordAtTheEndOfTheFileIsStillReadable() throws IOException {
        // Header (4) + the smallest possible message is shorter than the 8-byte checksummed header.
        StoredMessage tiny = StoredMessage.newBuilder().setOffset(1).build();
        assertTrue(4 + tiny.toByteArray().length < 8, "test premise: record shorter than the new header");
        appendLegacy(tiny);
        try (LogSegment seg = new LogSegment(segmentPath(), false)) {
            var r = seg.readRecord(0);
            assertEquals(1, r.message().getOffset());
            assertEquals(seg.getSize(), r.nextPosition());
        }
    }

    @Test
    void aFlippedPayloadByteIsDetectedInsteadOfBeingServed() throws IOException {
        long pos;
        try (LogSegment seg = new LogSegment(segmentPath(), false)) {
            pos = seg.append(msg(0, "important-payload"));
        }
        // Flip a bit inside the payload text; protobuf would still parse it into a different message.
        try (RandomAccessFile f = new RandomAccessFile(segmentPath().toFile(), "rw")) {
            long at = Files.size(segmentPath()) - 3;
            f.seek(at);
            int b = f.read();
            f.seek(at);
            f.write(b ^ 0x01);
        }
        try (LogSegment seg = new LogSegment(segmentPath(), false)) {
            assertThrows(CorruptRecordException.class, () -> seg.readRecord(pos));
        }
    }

    @Test
    void aCorruptedChecksumFieldIsDetected() throws IOException {
        try (LogSegment seg = new LogSegment(segmentPath(), false)) {
            seg.append(msg(0, "x"));
        }
        try (RandomAccessFile f = new RandomAccessFile(segmentPath().toFile(), "rw")) {
            f.seek(5);
            int b = f.read();
            f.seek(5);
            f.write(b ^ 0xFF);
        }
        try (LogSegment seg = new LogSegment(segmentPath(), false)) {
            assertThrows(CorruptRecordException.class, () -> seg.readRecord(0));
        }
    }

    @Test
    void findOffsetByTimestampWalksMixedFormats() throws IOException {
        appendLegacy(msg(0, "a").toBuilder().setTimestamp(10).build());
        try (LogSegment seg = new LogSegment(segmentPath(), false)) {
            seg.append(msg(1, "b").toBuilder().setTimestamp(20).build());
            assertEquals(1, seg.findOffsetByTimestamp(15));
        }
    }

    @Test
    void peekOffsetsMatchesFullReadsAcrossChunkBoundaries() throws IOException {
        appendLegacy(msg(0, "legacy-zero")); // offset 0 is omitted from the protobuf body
        appendLegacy(msg(1, "legacy-one"));
        try (LogSegment seg = new LogSegment(segmentPath(), false)) {
            for (int i = 2; i < 500; i++) {
                // mostly small records, with some that are bigger than the 64 KiB peek chunk
                String payload = (i % 97 == 0) ? "x".repeat(100_000) : "payload-" + i + "-" + "y".repeat(i % 700);
                seg.append(msg(i, payload));
            }

            java.util.List<Long> expected = new java.util.ArrayList<>();
            for (long pos = 0; pos < seg.getSize(); ) {
                var r = seg.readRecord(pos);
                expected.add(r.message().getOffset());
                pos = r.nextPosition();
            }
            assertEquals(500, expected.size());

            long[] all = seg.peekOffsets(0, 0, Long.MAX_VALUE, 10_000);
            assertEquals(expected, java.util.Arrays.stream(all).boxed().toList());

            long[] window = seg.peekOffsets(0, 150, 300, 10_000);
            assertEquals(expected.subList(150, 301), java.util.Arrays.stream(window).boxed().toList());

            long[] first7 = seg.peekOffsets(0, 0, Long.MAX_VALUE, 7);
            assertEquals(expected.subList(0, 7), java.util.Arrays.stream(first7).boxed().toList());

            assertEquals(0, seg.peekOffsets(0, 1000, Long.MAX_VALUE, 10).length);
        }
    }

    @Test
    void peekOffsetsStartsFromARecordBoundaryInTheMiddle() throws IOException {
        try (LogSegment seg = new LogSegment(segmentPath(), false)) {
            long p0 = seg.append(msg(10, "a"));
            long p1 = seg.append(msg(11, "b"));
            seg.append(msg(12, "c"));
            long[] fromMiddle = seg.peekOffsets(p1, 0, Long.MAX_VALUE, 10);
            assertArrayEquals(new long[] {11, 12}, fromMiddle);
            assertArrayEquals(new long[] {10, 11, 12}, seg.peekOffsets(p0, 0, Long.MAX_VALUE, 10));
        }
    }
}
