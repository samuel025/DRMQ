package com.drmq.broker.raft;

import com.drmq.protocol.RaftEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Persistent Raft log — the ordered sequence of commands that all nodes agree on.
 * Uses mmap (FileChannel.map) for zero-copy off-heap persistence.
 */
public class RaftLog {
    private static final Logger logger = LoggerFactory.getLogger(RaftLog.class);

    private static final int INITIAL_MAPPED_SIZE = 16 * 1024 * 1024; // 16 MB

    /**
     * On-disk record format. Every record is self-describing so that logs written before checksums
     * existed stay readable and the two formats can be mixed in one file:
     *
     * <pre>
     *   legacy : [int length            ][payload]            (length > 0, top bit clear)
     *   current: [int length | CRC_FLAG ][int crc32c][payload] (CRC over the payload bytes)
     * </pre>
     *
     * A zero header marks the end of the log. Note that an older broker cannot read current-format
     * records (it would treat the header as corrupt and truncate), so downgrading after new records
     * were written is not supported.
     */
    static final int CRC_FLAG = 0x80000000;
    private static final int MAX_RECORD_BYTES = 32 * 1024 * 1024; // above the 10 MiB payload cap plus envelope
    private static final int CURRENT_HEADER_BYTES = 8;

    private static final class RawRecord {
        final byte[] data;
        final int totalSize;
        RawRecord(byte[] data, int totalSize) { this.data = data; this.totalSize = totalSize; }
    }

    private static int crc32c(byte[] data) {
        java.util.zip.CRC32C crc = new java.util.zip.CRC32C();
        crc.update(data, 0, data.length);
        return (int) crc.getValue();
    }

    private static void writeRecord(ByteBuffer buf, byte[] data) {
        buf.putInt(data.length | CRC_FLAG);
        buf.putInt(crc32c(data));
        buf.put(data);
    }

    /** Read and verify one record at the buffer's position. */
    private static RawRecord readRecord(ByteBuffer buf) throws IOException {
        if (buf.remaining() < 4) throw new IOException("truncated record header");
        int header = buf.getInt();
        boolean hasCrc = (header & CRC_FLAG) != 0;
        int length = header & ~CRC_FLAG;
        if (length <= 0 || length > MAX_RECORD_BYTES) throw new IOException("invalid record length " + length);
        int expectedCrc = 0;
        if (hasCrc) {
            if (buf.remaining() < 4) throw new IOException("truncated record header");
            expectedCrc = buf.getInt();
        }
        if (buf.remaining() < length) throw new IOException("incomplete record (need " + length + " bytes)");
        byte[] data = new byte[length];
        buf.get(data);
        if (hasCrc && crc32c(data) != expectedCrc) {
            throw new IOException("CRC mismatch (record is corrupt)");
        }
        return new RawRecord(data, (hasCrc ? CURRENT_HEADER_BYTES : 4) + length);
    }

    /**
     * Copy one record verbatim (preserving its format) from {@code src} to {@code dst}. Does not
     * verify the CRC: compaction must not silently drop or rewrite what it cannot interpret. Throws an
     * unchecked exception on a nonsensical header so compact()'s racing-truncate handling applies.
     */
    private static void copyRecord(ByteBuffer src, ByteBuffer dst) {
        int header = src.getInt(src.position());
        int length = header & ~CRC_FLAG;
        if (length <= 0 || length > MAX_RECORD_BYTES) {
            throw new IllegalStateException("invalid record length " + length + " while copying log");
        }
        int size = ((header & CRC_FLAG) != 0 ? CURRENT_HEADER_BYTES : 4) + length;
        byte[] raw = new byte[size];
        src.get(raw);
        dst.put(raw);
    }

    private final Path logPath;
    private final List<RaftEntry> entries;       
    private final List<Long> filePositions;     
    
    private FileChannel fileChannel;
    private MappedByteBuffer mappedBuffer;
    private long logicalFileSize = 0;
    
    private long startIndex = 1;
    private final boolean fsyncEnabled;

    // Index/term of the last entry that was compacted away or covered by an installed snapshot
    // (always startIndex - 1 when set). Needed so getTermAt()/getLastTerm() stay correct when the
    // log is empty or a peer's prevLogIndex falls exactly on the compaction boundary.
    private final Path metaPath;
    private long snapshotIndex = 0;
    private long snapshotTerm = 0;

    // Bumped by every truncateFrom(). compact() copies the log outside the monitor, and comparing
    // sizes is not enough to notice that the tail it already copied was truncated and re-appended.
    private long truncationEpoch = 0;

    public RaftLog(Path dataDir, boolean fsyncEnabled) throws IOException {
        this.fsyncEnabled = fsyncEnabled;
        Path raftDir = dataDir.resolve("raft");
        Files.createDirectories(raftDir);
        this.logPath = raftDir.resolve("raft.log");
        this.metaPath = raftDir.resolve("raft.snapshot-meta");
        this.entries = new ArrayList<>();
        this.filePositions = new ArrayList<>();
        
        openChannelAndMap();
        recover();
        loadSnapshotMeta();
    }

    private void loadSnapshotMeta() {
        if (!Files.exists(metaPath)) return;
        try {
            java.util.Properties props = new java.util.Properties();
            try (InputStream in = Files.newInputStream(metaPath)) {
                props.load(in);
            }
            long idx = Long.parseLong(props.getProperty("index", "0"));
            long term = Long.parseLong(props.getProperty("term", "0"));
            // Only trust the metadata if it describes the entry immediately before the log start
            // (or an empty log). A mismatch means a crash interleaved compaction and the write.
            if (idx > 0 && (entries.isEmpty() ? true : idx == startIndex - 1)) {
                snapshotIndex = idx;
                snapshotTerm = term;
                if (entries.isEmpty()) {
                    startIndex = idx + 1;
                }
            }
        } catch (Exception e) {
            logger.warn("Ignoring unreadable raft snapshot metadata {}: {}", metaPath, e.getMessage());
        }
    }

    private void writeSnapshotMeta(long index, long term) throws IOException {
        java.util.Properties props = new java.util.Properties();
        props.setProperty("index", String.valueOf(index));
        props.setProperty("term", String.valueOf(term));
        Path tmp = metaPath.resolveSibling(metaPath.getFileName() + ".tmp");
        try (java.io.FileOutputStream fos = new java.io.FileOutputStream(tmp.toFile())) {
            props.store(fos, "Raft log compaction boundary");
            fos.getFD().sync();
        }
        Files.move(tmp, metaPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    /**
     * Record that everything up to and including {@code index} (whose term is {@code term}) is
     * covered by a snapshot. Entries at or below {@code index} are discarded, and the log then
     * starts at {@code index + 1}.
     */
    public void installSnapshotBoundary(long index, long term) throws IOException {
        long upTo;
        synchronized (this) {
            if (index + 1 < startIndex) return; // older than what we already compacted
            upTo = Math.min(index, getLastIndex());
        }
        if (upTo >= startIndex) {
            compact(upTo);
        }
        synchronized (this) {
            if (index + 1 < startIndex) return;
            if (!entries.isEmpty() && entries.get(0).getIndex() != index + 1) {
                return; // log changed concurrently; leave the existing boundary untouched
            }
            writeSnapshotMeta(index, term);
            snapshotIndex = index;
            snapshotTerm = term;
            startIndex = index + 1;
        }
    }

    private void openChannelAndMap() throws IOException {
        this.fileChannel = FileChannel.open(logPath, 
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        long fileSize = fileChannel.size();
        long mapSize = Math.max(fileSize, INITIAL_MAPPED_SIZE);
        this.mappedBuffer = fileChannel.map(FileChannel.MapMode.READ_WRITE, 0, mapSize);
    }
    
    private void ensureCapacity(int additionalBytes) throws IOException {
        if (logicalFileSize + additionalBytes > mappedBuffer.capacity()) {
            long newCapacity = Math.max(mappedBuffer.capacity() * 2L, logicalFileSize + additionalBytes + INITIAL_MAPPED_SIZE);
            if (newCapacity > Integer.MAX_VALUE) {
                if (logicalFileSize + additionalBytes > Integer.MAX_VALUE) {
                    throw new IOException("Raft log exceeded 2GB limit of MappedByteBuffer segment");
                }
                newCapacity = Integer.MAX_VALUE;
            }
            int pos = mappedBuffer.position();
            mappedBuffer = fileChannel.map(FileChannel.MapMode.READ_WRITE, 0, newCapacity);
            mappedBuffer.position(pos);
        }
    }

    private void recover() throws IOException {
        long fileLength = fileChannel.size();
        if (fileLength == 0) {
            logger.info("Raft log is empty, starting fresh");
            return;
        }

        mappedBuffer.position(0);
        int count = 0;
        
        while (mappedBuffer.position() < fileLength) {
            long entryStart = mappedBuffer.position();
            try {
                if (mappedBuffer.remaining() < 4) break;

                if (mappedBuffer.getInt(mappedBuffer.position()) == 0) { // end-of-log marker
                    logicalFileSize = entryStart;
                    break;
                }

                byte[] data;
                try {
                    data = readRecord(mappedBuffer).data;
                } catch (IOException bad) {
                    logger.error("Raft log corrupt at pos {} ({}); discarding this entry and everything after it",
                            entryStart, bad.getMessage());
                    logicalFileSize = entryStart;
                    break;
                }

                RaftEntry entry = RaftEntry.parseFrom(data);
                if (!entries.isEmpty()) {
                    long prevIndex = entries.get(entries.size() - 1).getIndex();
                    if (entry.getIndex() != prevIndex + 1) {
                        logger.error("Raft log recovery detected non-sequential entry index {} following {} at pos {}. Truncating corrupted tail.",
                                entry.getIndex(), prevIndex, entryStart);
                        logicalFileSize = entryStart;
                        break;
                    }
                }
                entries.add(entry.toBuilder().clearPayload().build());
                filePositions.add(entryStart);
                count++;
                logicalFileSize = mappedBuffer.position();
            } catch (Exception e) {
                logger.warn("Error during raft log recovery at pos {}, truncating", entryStart);
                logicalFileSize = entryStart;
                break;
            }
        }
        
        // Truncate file physical size to logical file size to remove garbage
        fileChannel.truncate(logicalFileSize);
        mappedBuffer = fileChannel.map(FileChannel.MapMode.READ_WRITE, 0, Math.max(logicalFileSize, INITIAL_MAPPED_SIZE));
        mappedBuffer.position((int) logicalFileSize);
        
        if (!entries.isEmpty()) {
            startIndex = entries.get(0).getIndex();
        }
        logger.info("Raft log recovered: {} entries, startIndex={}, lastIndex={}, lastTerm={}, logicalFileSize={}",
                count, startIndex, getLastIndex(), getLastTerm(), logicalFileSize);
    }

    public synchronized void append(RaftEntry entry) throws IOException {
        if (!entries.isEmpty()) {
            long expected = getLastIndex() + 1;
            if (entry.getIndex() != expected) {
                throw new IllegalStateException(String.format(
                    "Non-monotonic Raft append: expected index %d, got %d (lastIndex=%d)",
                    expected, entry.getIndex(), getLastIndex()
                ));
            }
        }
        byte[] data = entry.toByteArray();
        ensureCapacity(CURRENT_HEADER_BYTES + data.length);
        
        long entryStart = logicalFileSize;
        mappedBuffer.position((int) entryStart);
        
        writeRecord(mappedBuffer, data);
        
        logicalFileSize = mappedBuffer.position();
        
        if (fsyncEnabled) {
            mappedBuffer.force();
        }
        
        entries.add(entry.toBuilder().clearPayload().build());
        filePositions.add(entryStart);
        logger.debug("Appended raft entry: index={}, term={}", entry.getIndex(), entry.getTerm());
    }

    public synchronized void append(List<RaftEntry> batch) throws IOException {
        appendBatch(batch, fsyncEnabled);
    }

    public synchronized void appendWithoutSync(List<RaftEntry> batch) throws IOException {
        appendBatch(batch, false);
    }

    public void sync() throws IOException {
        if (!fsyncEnabled) return;
        MappedByteBuffer buffer;
        synchronized (this) {
            buffer = mappedBuffer;
        }
        buffer.force();
    }

    private void appendBatch(List<RaftEntry> batch, boolean forceNow) throws IOException {
        if (batch.isEmpty()) return;
        
        if (!entries.isEmpty()) {
            long expected = getLastIndex() + 1;
            if (batch.get(0).getIndex() != expected) {
                throw new IllegalStateException(String.format(
                    "Non-monotonic Raft batch append: expected starting index %d, got %d (lastIndex=%d)",
                    expected, batch.get(0).getIndex(), getLastIndex()
                ));
            }
        }
        for (int i = 1; i < batch.size(); i++) {
            if (batch.get(i).getIndex() != batch.get(i - 1).getIndex() + 1) {
                throw new IllegalStateException(String.format(
                    "Non-monotonic Raft batch: entry at %d has index %d, expected %d",
                    i, batch.get(i).getIndex(), batch.get(i - 1).getIndex() + 1
                ));
            }
        }
        
        int totalRequired = 0;
        List<byte[]> serializedBatch = new ArrayList<>(batch.size());
        for (RaftEntry entry : batch) {
            byte[] data = entry.toByteArray();
            serializedBatch.add(data);
            totalRequired += CURRENT_HEADER_BYTES + data.length;
        }
        
        ensureCapacity(totalRequired);
        
        mappedBuffer.position((int) logicalFileSize);
        List<Long> newPositions = new ArrayList<>(batch.size());
        
        for (byte[] data : serializedBatch) {
            newPositions.add((long) mappedBuffer.position());
            writeRecord(mappedBuffer, data);
        }
        
        logicalFileSize = mappedBuffer.position();
        
        if (forceNow) {
            mappedBuffer.force();
        }
        
        for (RaftEntry e : batch) {
            entries.add(e.toBuilder().clearPayload().build());
        }
        filePositions.addAll(newPositions);
        logger.debug("Appended {} raft entries (indices {} to {})", 
                batch.size(), batch.get(0).getIndex(), batch.get(batch.size() - 1).getIndex());
    }

    public RaftEntry getEntry(long index) {
        byte[] data;
        long pos;
        java.nio.ByteBuffer buf;
        synchronized (this) {
            if (index < startIndex || index > getLastIndex()) {
                return null;
            }
            int listIndex = (int) (index - startIndex);
            if (listIndex >= filePositions.size()) {
                return null;
            }
            pos = filePositions.get(listIndex);
            buf = mappedBuffer.duplicate();
        }
        try {
            buf.position((int) pos);
            data = readRecord(buf).data;
        } catch (Exception e) {
            logger.error("Failed to read raft entry at index {} from mapped buffer", index, e);
            return null;
        }
        try {
            return RaftEntry.parseFrom(data);
        } catch (Exception e) {
            logger.error("Failed to parse raft entry at index {}", index, e);
            return null;
        }
    }

    public static final int MAX_ENTRIES_PER_RPC = 500;

    public synchronized List<RaftEntry> getEntriesFrom(long fromIndex) {
        return getEntriesFrom(fromIndex, MAX_ENTRIES_PER_RPC);
    }

    public List<RaftEntry> getEntriesFrom(long fromIndex, int maxEntries) {
        List<byte[]> rawDataList = new ArrayList<>();
        int maxBytes = 8 * 1024 * 1024; // 8 MB limit per RPC
        java.nio.ByteBuffer buf;
        long startPos;
        int countToRead;
        
        synchronized (this) {
            if (fromIndex < startIndex || fromIndex > getLastIndex() + 1) {
                return Collections.emptyList();
            }
            if (fromIndex == getLastIndex() + 1) {
                return Collections.emptyList();
            }
            int from = (int) (fromIndex - startIndex);
            if (from < 0 || from >= filePositions.size()) {
                return Collections.emptyList();
            }
            startPos = filePositions.get(from);
            buf = mappedBuffer.duplicate();
            countToRead = Math.min(maxEntries, filePositions.size() - from);
        }
        
        try {
            buf.position((int) startPos);
            long currentBytes = 0;
            for (int i = 0; i < countToRead; i++) {
                byte[] data = readRecord(buf).data;
                if (i > 0 && currentBytes + data.length > maxBytes) {
                    break;
                }
                rawDataList.add(data);
                currentBytes += data.length;
            }
        } catch (Exception e) {
            logger.error("Failed to read raft entries from mapped buffer", e);
        }
        
        List<RaftEntry> result = new ArrayList<>(rawDataList.size());
        for (byte[] data : rawDataList) {
            try {
                result.add(RaftEntry.parseFrom(data));
            } catch (Exception e) {
                logger.error("Failed to parse raft entry", e);
            }
        }
        return result;
    }

    public synchronized long getLastIndex() {
        if (entries.isEmpty()) return Math.max(0, startIndex - 1);
        return entries.get(entries.size() - 1).getIndex();
    }

    public synchronized void setStartIndex(long index) {
        this.startIndex = index;
    }

    public synchronized long getStartIndex() {
        return startIndex;
    }

    public synchronized long getLastTerm() {
        if (entries.isEmpty()) return snapshotIndex > 0 && snapshotIndex == startIndex - 1 ? snapshotTerm : 0;
        return entries.get(entries.size() - 1).getTerm();
    }

    public synchronized long getLogicalFileSize() {
        return logicalFileSize;
    }

    public synchronized long getTermAt(long index) {
        if (index == 0) return 0;
        if (index == snapshotIndex && snapshotIndex == startIndex - 1) return snapshotTerm;
        if (index < startIndex || index > getLastIndex()) {
            return 0;
        }
        int listIndex = (int) (index - startIndex);
        return entries.get(listIndex).getTerm();
    }

    public synchronized int size() {
        return entries.size();
    }

    public synchronized void truncateFrom(long fromIndex) throws IOException {
        truncate(fromIndex, fsyncEnabled);
    }

    public synchronized void truncateFromWithoutSync(long fromIndex) throws IOException {
        truncate(fromIndex, false);
    }

    private void truncate(long fromIndex, boolean forceNow) throws IOException {
        if (fromIndex < startIndex || fromIndex > getLastIndex() + 1) {
            return;
        }
        if (fromIndex == getLastIndex() + 1) {
            return;
        }

        int removeFromListIndex = (int) (fromIndex - startIndex);
        long truncateToPosition = filePositions.get(removeFromListIndex);

        logger.warn("Truncating raft log from index {} (removing {} entries, truncating file to byte {})",
                fromIndex, entries.size() - removeFromListIndex, truncateToPosition);

        truncationEpoch++;
        long oldLogicalFileSize = logicalFileSize;
        logicalFileSize = truncateToPosition;

        // Do NOT shrink the file or remap. Readers (compaction, replication, apply) work on
        // duplicate() views of the current mapping outside the monitor; shrinking the file under
        // them makes any access past the new EOF raise SIGBUS (InternalError), which is an Error and
        // not caught by their catch (Exception). Instead zero the discarded tail in place: recovery
        // stops at a zero length prefix, the zeroing also removes stale bytes that could otherwise be
        // mistaken for a valid entry after shorter data is appended, and close()/recover() shrink the
        // file to the logical size later when no readers exist.
        java.nio.ByteBuffer zeroing = mappedBuffer.duplicate();
        zeroing.position((int) truncateToPosition);
        int toZero = (int) Math.min(oldLogicalFileSize, mappedBuffer.capacity()) - (int) truncateToPosition;
        byte[] zeros = new byte[Math.min(Math.max(toZero, 0), 64 * 1024)];
        while (toZero > 0) {
            int n = Math.min(toZero, zeros.length);
            zeroing.put(zeros, 0, n);
            toZero -= n;
        }
        mappedBuffer.position((int) logicalFileSize);

        if (forceNow) {
            mappedBuffer.force();
        }

        entries.subList(removeFromListIndex, entries.size()).clear();
        filePositions.subList(removeFromListIndex, filePositions.size()).clear();
    }

    public void compact(long upToIndex) throws IOException {
        long epochBefore;
        synchronized (this) {
            epochBefore = truncationEpoch;
        }
        try {
            doCompact(upToIndex);
        } catch (RuntimeException e) {
            // The copy phase reads the mapping outside the monitor. If a truncation rewrote the
            // region meanwhile it can see torn data (BufferUnderflow, negative lengths, ...). That
            // is expected, not a failure: discard the temp file and let the next pass retry.
            boolean truncatedMeanwhile;
            synchronized (this) {
                truncatedMeanwhile = truncationEpoch != epochBefore;
            }
            if (!truncatedMeanwhile) throw e;
            logger.debug("Compaction aborted: log was truncated while it was being copied");
            new java.io.File(logPath.getParent().toFile(), logPath.getFileName().toString() + ".tmp").delete();
        }
    }

    private void doCompact(long upToIndex) throws IOException {
        int removeCount;
        int initialSize;
        long compactedTerm;
        long epochAtStart;
        
        synchronized(this) {
            if (upToIndex < startIndex || upToIndex > getLastIndex()) {
                return;
            }
            removeCount = (int) (upToIndex - startIndex + 1);
            initialSize = entries.size();
            compactedTerm = entries.get(removeCount - 1).getTerm();
            epochAtStart = truncationEpoch;
        }
        
        java.io.File tempFile = new java.io.File(logPath.getParent().toFile(), logPath.getFileName().toString() + ".tmp");
        List<Long> newPositions = new ArrayList<>(initialSize - removeCount);
        
        long newLogicalFileSize = 0;
        try (FileChannel tempChannel = FileChannel.open(tempFile.toPath(), StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            
            MappedByteBuffer tempMapped = tempChannel.map(FileChannel.MapMode.READ_WRITE, 0, Math.max(logicalFileSize, INITIAL_MAPPED_SIZE));
            
            long startReadPos;
            java.nio.MappedByteBuffer readerBuffer;
            synchronized(this) {
                if (removeCount < initialSize) {
                    startReadPos = filePositions.get(removeCount);
                } else {
                    startReadPos = logicalFileSize;
                }
                readerBuffer = (java.nio.MappedByteBuffer) mappedBuffer.duplicate();
            }
            
            readerBuffer.position((int) startReadPos);
            
            for (int i = removeCount; i < initialSize; i++) {
                newPositions.add((long) tempMapped.position());
                copyRecord(readerBuffer, tempMapped);
            }
            
            newLogicalFileSize = tempMapped.position();
            if (fsyncEnabled) tempMapped.force();
            tempChannel.truncate(newLogicalFileSize);
        }
        
        while (true) {
            int currentSize;
            int addedCount;
            long startReadPos;
            long currentLogicalFileSize;
            java.nio.MappedByteBuffer readerBuffer;

            synchronized(this) {
                if (entries.size() < initialSize || truncationEpoch != epochAtStart) {
                    // The log shrank or was truncated (and possibly regrown with different
                    // entries) while we were copying; our copy can't be trusted.
                    tempFile.delete();
                    return;
                }
                currentSize = entries.size();
                addedCount = currentSize - initialSize;

                if (addedCount == 0) {
                    // Persist the new boundary (index, term) BEFORE the swap: after a crash a
                    // stale record is detected and ignored, but a missing one would lose the term.
                    writeSnapshotMeta(upToIndex, compactedTerm);
                    fileChannel.close();
                    try {
                        java.nio.file.Files.move(tempFile.toPath(), logPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                    } catch (Exception e) {
                        try {
                            openChannelAndMap();
                        } catch (Exception ignore) {
                        }
                        throw e;
                    }

                    try {
                        openChannelAndMap();
                        logicalFileSize = newLogicalFileSize;
                        mappedBuffer.position((int) logicalFileSize);
                    } catch (IOException e) {
                        throw new IOException("Failed to reopen compacted log: " + logPath, e);
                    }

                    entries.subList(0, removeCount).clear();
                    filePositions.clear();
                    filePositions.addAll(newPositions);
                    startIndex = upToIndex + 1;
                    snapshotIndex = upToIndex;
                    snapshotTerm = compactedTerm;

                    logger.debug("Compacted Raft log on disk up to index {}", upToIndex);
                    return;
                }

                startReadPos = filePositions.get(initialSize);
                currentLogicalFileSize = logicalFileSize;
                readerBuffer = (java.nio.MappedByteBuffer) mappedBuffer.duplicate();
            }

            try (FileChannel tempChannel = FileChannel.open(tempFile.toPath(), StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                long dataLengthToRead = currentLogicalFileSize - startReadPos;
                long mapSize = Math.max(newLogicalFileSize + dataLengthToRead, INITIAL_MAPPED_SIZE);
                MappedByteBuffer tempMapped = tempChannel.map(FileChannel.MapMode.READ_WRITE, 0, mapSize);
                tempMapped.position((int) newLogicalFileSize);

                readerBuffer.position((int) startReadPos);
                for (int i = 0; i < addedCount; i++) {
                    newPositions.add((long) tempMapped.position());
                    copyRecord(readerBuffer, tempMapped);
                }

                newLogicalFileSize = tempMapped.position();
                if (fsyncEnabled) tempMapped.force();
                tempChannel.truncate(newLogicalFileSize);
            }
            initialSize = currentSize;
        }
    }

    public synchronized void close() throws IOException {
        if (fileChannel != null && fileChannel.isOpen()) {
            fileChannel.truncate(logicalFileSize);
            fileChannel.close();
        }
    }
}
