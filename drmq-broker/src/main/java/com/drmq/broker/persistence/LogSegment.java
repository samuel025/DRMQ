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
