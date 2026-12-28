package com.drmq.broker.persistence;

import com.drmq.broker.BrokerMetrics;
import com.drmq.protocol.StoredMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * A single log file (WAL segment) for one topic.
 * File format, repeated:
 * <ul>
 *   <li>current: {@code [int length | CRC_FLAG][int crc32c of payload][StoredMessage protobuf bytes]}</li>
 *   <li>legacy (still readable, may be mixed in the same file): {@code [int length][StoredMessage protobuf bytes]}</li>
 * </ul>
 * The two are told apart by the high bit of the first int, which a legacy length can never have set.
 */
public class LogSegment implements AutoCloseable {
    private static final Logger logger = LoggerFactory.getLogger(LogSegment.class);
    /**
     * Largest serialized record accepted. Deliberately above the 10 MiB client payload limit so a maximum-size
     * payload plus its protobuf envelope (topic, key, offsets, timestamps) always fits; if the two were equal a
     * maximal produce request would pass the edge check and then fail on every node at apply time.
     */
    public static final int MAX_MESSAGE_SIZE = 32 * 1024 * 1024;

    private static final int CRC_FLAG = 0x80000000;
    private static final int LEGACY_HEADER_BYTES = 4;
    private static final int CURRENT_HEADER_BYTES = 8;

    /** A message read from the segment plus where the next record starts. */
    public record Record(StoredMessage message, long nextPosition) { }

    private static int crc32c(byte[] data) {
        java.util.zip.CRC32C crc = new java.util.zip.CRC32C();
        crc.update(data, 0, data.length);
        return (int) crc.getValue();
    }

    private final Path filePath;
    private final FileChannel fileChannel;
    private final long baseOffset;
    private volatile long currentSize; 
    private final boolean fsyncEnabled;

    public LogSegment(Path filePath, boolean fsyncEnabled) throws IOException {
        this.filePath = filePath;
        this.fsyncEnabled = fsyncEnabled;
        String fileName = filePath.getFileName().toString();
        try {
            this.baseOffset = Long.parseLong(fileName.substring(0, fileName.indexOf('.')));
        } catch (NumberFormatException e) {
            throw new IOException("Invalid log segment filename format: " + fileName, e);
        }
        this.fileChannel = FileChannel.open(filePath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);
        this.currentSize = fileChannel.size();
        logger.info("Opened log segment: {} (size: {} bytes)", this.filePath, currentSize);
    }

    /**
     * Append a message to the log segment.
     * @param message The message to append.
     * @return The starting position of the message in the file.
     * @throws IOException If a write error occurs.
     * @throws IllegalArgumentException If message exceeds MAX_MESSAGE_SIZE.
     */
    public synchronized long append(StoredMessage message) throws IOException {
        long startNanos = System.nanoTime();
        byte[] messageBytes = message.toByteArray();
        
        if (messageBytes.length > MAX_MESSAGE_SIZE) {
            throw new IllegalArgumentException(
                "Message size " + messageBytes.length + " bytes exceeds maximum allowed size " + 
                MAX_MESSAGE_SIZE + " bytes. Message cannot be persisted.");
        }
        
        ByteBuffer buffer = ByteBuffer.allocate(CURRENT_HEADER_BYTES + messageBytes.length);
        buffer.putInt(messageBytes.length | CRC_FLAG);
        buffer.putInt(crc32c(messageBytes));
        buffer.put(messageBytes);
        buffer.flip();

        long position = currentSize;
        while (buffer.hasRemaining()) {
            fileChannel.write(buffer, position + buffer.position());
        }
        
        currentSize += buffer.limit();
        BrokerMetrics.get().recordLogAppend(buffer.limit(), System.nanoTime() - startNanos);
        return position;
    }

    /**
     * Append a batch of messages atomically with a single fsync (Group Commit).
     * All messages are written sequentially, then fileChannel.force(true) is called once.
     * If a write fails mid-batch, the segment is truncated back to its original size.
     *
     * @param messages The list of messages to append.
     * @return A list of starting byte positions for each message in the batch.
     * @throws IOException If a write or fsync error occurs.
     */
    public synchronized List<Long> appendBatch(List<StoredMessage> messages) throws IOException {
        long startNanos = System.nanoTime();
        long originalSize = currentSize;
        List<Long> positions = new ArrayList<>(messages.size());
        int totalBytesWritten = 0;

        try {
            int totalBatchSize = 0;
            List<byte[]> serializedMessages = new ArrayList<>(messages.size());
            for (StoredMessage message : messages) {
                byte[] messageBytes = message.toByteArray();
                if (messageBytes.length > MAX_MESSAGE_SIZE) {
                    throw new IllegalArgumentException(
                        "Message size " + messageBytes.length + " bytes exceeds maximum allowed size " +
                        MAX_MESSAGE_SIZE + " bytes. Message cannot be persisted.");
                }
                serializedMessages.add(messageBytes);
                totalBatchSize += CURRENT_HEADER_BYTES + messageBytes.length;
            }

            ByteBuffer buffer = ByteBuffer.allocate(totalBatchSize);
            for (byte[] messageBytes : serializedMessages) {
                positions.add(currentSize + buffer.position());
                buffer.putInt(messageBytes.length | CRC_FLAG);
                buffer.putInt(crc32c(messageBytes));
                buffer.put(messageBytes);
            }
            buffer.flip();

            long position = currentSize;
            while (buffer.hasRemaining()) {
                fileChannel.write(buffer, position + buffer.position());
            }
            currentSize += totalBatchSize;
            totalBytesWritten = totalBatchSize;

            if (fsyncEnabled) {
                fileChannel.force(true);
            }

        } catch (IOException e) {
            logger.warn("Batch write failed at position {}. Truncating segment {} back to {}",
                    currentSize, filePath, originalSize);
            try {
                fileChannel.truncate(originalSize);
                currentSize = originalSize;
            } catch (IOException truncateEx) {
                logger.error("Failed to truncate segment {} after batch write failure", filePath, truncateEx);
            }
            throw e;
        }

        BrokerMetrics.get().recordLogAppend(totalBytesWritten, System.nanoTime() - startNanos);
        return positions;
    }

    /**
     * Read a message from the specified position.
     * Handles short reads and validates message length to prevent OOM and corruption.
     * @param position The position to read from.
     * @return The stored message.
     * @throws IOException If a read error occurs or data is corrupt.
     */
    public StoredMessage read(long position) throws IOException {
        return readRecord(position).message();
    }

    /**
     * Read and verify the record at {@code position}, returning it together with the position of the next one
     * (records have two on-disk formats, so callers must not compute the next position themselves).
     * @throws CorruptRecordException on a bad length, truncated record, checksum mismatch or unparseable body.
     */
    public Record readRecord(long position) throws IOException {
        long startNanos = System.nanoTime();
        // One read for the whole 8-byte header; a legacy record at the very end of the file can be shorter.
        ByteBuffer headerBuffer = ByteBuffer.allocate(CURRENT_HEADER_BYTES);
        readAtLeast(headerBuffer, position, LEGACY_HEADER_BYTES, "message length");
        headerBuffer.flip();
        int header = headerBuffer.getInt();
        boolean hasCrc = (header & CRC_FLAG) != 0;
        int length = header & ~CRC_FLAG;

        if (length <= 0) {
            throw new CorruptRecordException("Invalid message length " + length + " at position " + position +
                                  ". Possible data corruption.");
        }
        if (length > MAX_MESSAGE_SIZE) {
            throw new CorruptRecordException("Message length " + length + " exceeds maximum allowed size " +
                                  MAX_MESSAGE_SIZE + " at position " + position +
                                  ". Possible data corruption or OOM attack.");
        }

        int expectedCrc = 0;
        int headerBytes = LEGACY_HEADER_BYTES;
        if (hasCrc) {
            if (headerBuffer.remaining() < 4) {
                throw new CorruptRecordException("Unexpected EOF while reading checksum at position " + position);
            }
            expectedCrc = headerBuffer.getInt();
            headerBytes = CURRENT_HEADER_BYTES;
        }

        ByteBuffer messageBuffer = ByteBuffer.allocate(length);
        readFully(messageBuffer, position + headerBytes, "message body");
        byte[] data = messageBuffer.array();

        if (hasCrc && crc32c(data) != expectedCrc) {
            throw new CorruptRecordException("Checksum mismatch at position " + position + " (record is corrupt)");
        }

        StoredMessage message;
        try {
            message = StoredMessage.parseFrom(data);
        } catch (com.google.protobuf.InvalidProtocolBufferException e) {
            throw new CorruptRecordException("Failed to parse message at position " + position, e);
        }
        long recordBytes = (long) headerBytes + length;
        BrokerMetrics.get().recordLogRead(recordBytes, System.nanoTime() - startNanos);
        return new Record(message, position + recordBytes);
    }

    private static final int PEEK_CHUNK_BYTES = 64 * 1024;
    /** A varint-encoded long is at most 10 bytes; plus the one-byte field tag. */
    private static final int OFFSET_PREFIX_BYTES = 11;

    /**
     * Finds the offsets of records without parsing their bodies: one chunked read per 64 KiB instead of
     * several reads per record, and no protobuf parsing, checksum or copy of payloads. Used to work out where
     * a lease ends without paying for the messages themselves; whoever serves the bytes verifies them.
     *
     * <p>Stops after {@code maxCount} offsets, at the first offset above {@code maxOffset}, or at the end
     * of the segment. Offsets below {@code minOffset} are skipped.
     *
     * @param startPosition byte position of a record boundary (0 or a sparse-index entry)
     * @return the offsets found, ascending
     */
    public long[] peekOffsets(long startPosition, long minOffset, long maxOffset, int maxCount) throws IOException {
        long[] out = new long[Math.max(1, Math.min(maxCount, 1024))];
        int n = 0;
        long size = currentSize;
        long pos = startPosition;
        ByteBuffer buf = ByteBuffer.allocate(PEEK_CHUNK_BYTES);

        while (pos < size && n < maxCount) {
            buf.clear();
            int read = fileChannel.read(buf, pos);
            if (read <= 0) break;
            buf.flip();

            int p = 0;
            while (n < maxCount) {
                int avail = buf.limit() - p;
                if (avail < LEGACY_HEADER_BYTES) break;
                int header = buf.getInt(p);
                boolean hasCrc = (header & CRC_FLAG) != 0;
                int length = header & ~CRC_FLAG;
                if (length <= 0 || length > MAX_MESSAGE_SIZE) {
                    throw new CorruptRecordException("Invalid message length " + length + " at position " + (pos + p));
                }
                int headerBytes = hasCrc ? CURRENT_HEADER_BYTES : LEGACY_HEADER_BYTES;
                long recordEnd = pos + p + headerBytes + length;
                if (recordEnd > size) {
                    return java.util.Arrays.copyOf(out, n); // a record still being written
                }
                int bodyPrefix = Math.min(length, OFFSET_PREFIX_BYTES);
                if (avail < headerBytes + bodyPrefix) break; // the header or offset prefix is cut off by the chunk

                long offset = decodeOffset(buf, p + headerBytes, bodyPrefix);
                if (offset > maxOffset) {
                    return java.util.Arrays.copyOf(out, n);
                }
                if (offset >= minOffset) {
                    if (n == out.length) out = java.util.Arrays.copyOf(out, out.length * 2);
                    out[n++] = offset;
                }
                p += headerBytes + length;
                if (p >= buf.limit()) break;
            }

            if (p == 0) {
                // No whole record fitted in the chunk (a very large record, or a short read): take it the slow way.
                Record r = readRecord(pos);
                long offset = r.message().getOffset();
                if (offset > maxOffset) break;
                if (offset >= minOffset) {
                    if (n == out.length) out = java.util.Arrays.copyOf(out, out.length * 2);
                    out[n++] = offset;
                }
                pos = r.nextPosition();
            } else {
                pos += p;
            }
        }
        return java.util.Arrays.copyOf(out, n);
    }

    /**
     * StoredMessage field 1 is the offset (varint). protobuf omits a field holding its default value, so a
     * record whose body does not start with that tag is offset 0.
     */
    private static long decodeOffset(ByteBuffer buf, int bodyStart, int available) throws CorruptRecordException {
        if ((buf.get(bodyStart) & 0xFF) != 0x08) {
            return 0;
        }
        long value = 0;
        int shift = 0;
        for (int i = 1; i < available; i++) {
            int b = buf.get(bodyStart + i) & 0xFF;
            value |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return value;
            }
            shift += 7;
        }
        throw new CorruptRecordException("Unterminated offset varint at record body");
    }

    /** Reads until at least {@code minBytes} are in the buffer, taking more if one read returns more. */
    private void readAtLeast(ByteBuffer buffer, long position, int minBytes, String what) throws IOException {
        long at = position;
        while (buffer.position() < minBytes) {
            int read = fileChannel.read(buffer, at);
            if (read == -1) {
                throw new CorruptRecordException("Unexpected EOF while reading " + what + " at position " + position);
            }
            at += read;
        }
    }

    private void readFully(ByteBuffer buffer, long position, String what) throws IOException {
        long at = position;
        while (buffer.hasRemaining()) {
            int read = fileChannel.read(buffer, at);
            if (read == -1) {
                throw new CorruptRecordException("Unexpected EOF while reading " + what + " at position " + position);
            }
            at += read;
        }
    }

    public long getSize() {
        return currentSize;
    }

    public long getBaseOffset() {
        return baseOffset;
    }

    public Path getFilePath() {
        return filePath;
    }

    public long getLastModified() throws IOException {
        return java.nio.file.Files.getLastModifiedTime(filePath).toMillis();
    }

    public void delete() throws IOException {
        close();
        java.nio.file.Files.deleteIfExists(filePath);
        logger.info("Deleted log segment: {}", filePath);
    }

    public void forceFlush() throws IOException {
        fileChannel.force(true);
    }

    public synchronized void truncate(long size) throws IOException {
        if (size < currentSize) {
            logger.warn("Truncating log segment {} from {} to {}", filePath, currentSize, size);
            fileChannel.truncate(size);
            fileChannel.force(true);
            this.currentSize = size;
        }
    }

    /**
     * Linearly scans the segment to find the first offset with timestamp >= targetTimestamp.
     * @param targetTimestamp the timestamp to search for.
     * @return the offset, or -1 if no message in this segment matches.
     */
    public long findOffsetByTimestamp(long targetTimestamp) throws IOException {
        long position = 0;
        long foundOffset = -1;
        long snapshotSize = currentSize;
        while (position < snapshotSize) {
            try {
                Record rec = readRecord(position);
                StoredMessage msg = rec.message();
                if (msg.getTimestamp() >= targetTimestamp) {
                    foundOffset = msg.getOffset();
                    break;
                }
                position = rec.nextPosition();
            } catch (CorruptRecordException e) {
                logger.warn("Corrupt record found while searching segment {} at pos {}", filePath, position);
                break;
            }
        }
        return foundOffset;
    }

    @Override
    public void close() throws IOException {
        if (fileChannel.isOpen()) {
            fileChannel.close();
        }
    }
}
