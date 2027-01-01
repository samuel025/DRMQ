package com.drmq.broker;

import com.drmq.broker.persistence.LogManager;
import com.drmq.broker.persistence.LogSegment;
import com.drmq.protocol.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.net.URI;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import com.drmq.broker.persistence.CorruptRecordException;
import com.drmq.broker.persistence.ArchiveUnavailableException;
import com.drmq.broker.persistence.InfinityLogResolver;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.regions.Region;

/**
 * Message storage for the broker.
 */
public class MessageStore implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(MessageStore.class);

    private final AtomicLong globalOffset = new AtomicLong(0);
    private final AtomicLong lastAppliedRaftIndex = new AtomicLong(-1);
    private final LogManager logManager;
    private final BrokerConfig config;
    private final ScheduledExecutorService cleanerScheduler = Executors.newSingleThreadScheduledExecutor();
    private S3Client s3Client;
    private InfinityLogResolver infinityLogResolver;

    // Topic -> Offset -> Byte Position in log file (Sparse Index)
    private final ConcurrentHashMap<String, ConcurrentSkipListMap<Long, Long>> topicIndex = new ConcurrentHashMap<>();
    
    // Topic -> Total number of messages
    private final ConcurrentHashMap<String, AtomicLong> topicMessageCounts = new ConcurrentHashMap<>();

    // Topic -> Highest offset appended
    private final ConcurrentHashMap<String, AtomicLong> topicHeadOffsets = new ConcurrentHashMap<>();
    
    // In-memory cache for recent messages (Topic -> BoundedMessageCache)
    private final ConcurrentHashMap<String, BoundedMessageCache> messageCache = new ConcurrentHashMap<>();
    
    // Per-topic locks for append synchronization
    private final ConcurrentHashMap<String, ReentrantLock> topicLocks = new ConcurrentHashMap<>();
    
    private static final int MAX_CACHE_SIZE_PER_TOPIC = 1000;
    /** Add an index entry roughly every this many bytes of segment data (per topic, independent of offset values). */
    private static final int INDEX_INTERVAL_BYTES = 64 * 1024;
    private static final int MAX_INDEX_ENTRIES = 10000;


    private final Object messageMonitor = new Object();
    private final AtomicLong messageSignal = new AtomicLong(0);

    public MessageStore(LogManager logManager, BrokerConfig config) {
        this.logManager = logManager;
        this.config = config;
        
        if (config.getS3ArchiveBucket() != null && !config.getS3ArchiveBucket().isEmpty()) {
            S3ClientBuilder builder = S3Client.builder()
                .region(Region.of(config.getS3ArchiveRegion()))
                // A stuck archive must not hold a consumer's request (or the retention thread) forever.
                .overrideConfiguration(c -> c.apiCallTimeout(java.time.Duration.ofMillis(config.getS3TimeoutMs())));
            if (config.getS3ArchiveEndpoint() != null && !config.getS3ArchiveEndpoint().isEmpty()) {
                builder.endpointOverride(URI.create(config.getS3ArchiveEndpoint()))
                       .forcePathStyle(true);
            }
            this.s3Client = builder.build();
            this.infinityLogResolver = new InfinityLogResolver(this.s3Client, config, logManager);
            logger.info("S3 Archiving enabled for bucket: {} (Endpoint: {})", 
                config.getS3ArchiveBucket(), 
                config.getS3ArchiveEndpoint() != null ? config.getS3ArchiveEndpoint() : "default");
        }

        long retentionMs = config.getLogRetentionMs();
        if (retentionMs > 0) {
            cleanerScheduler.scheduleWithFixedDelay(() -> {
                try {
                    cleanupOldSegments();
                } catch (Throwable t) { // an escaping exception would cancel all future runs
                    logger.error("Segment cleanup failed", t);
                }
            }, 5, 10, TimeUnit.SECONDS);
        }
    }

    public boolean isFsyncEnabled() {
        return config != null && config.isLogSegmentFsync();
    }

    /**
     * Recovery: Rebuild the index from log files on disk.
     */
    public void recover() throws IOException {
        recoverInternal(true);
    }

    private volatile com.drmq.broker.raft.ProducerSequenceTable stampTable;
    private volatile StandaloneProducerDedup standaloneDedup;

    StandaloneProducerDedup standaloneDedup() {
        StandaloneProducerDedup d = standaloneDedup;
        if (d == null) {
            synchronized (this) {
                d = standaloneDedup;
                if (d == null) {
                    d = new StandaloneProducerDedup(this);
                    standaloneDedup = d;
                }
            }
        }
        return d;
    }

    public void trackProducerStamps(com.drmq.broker.raft.ProducerSequenceTable table) {
        this.stampTable = table;
    }

    /**
     * @param applyCheckpoint true on process start: records past the durable flush checkpoint may be only
     *        partly on disk, so drop them and let Raft replay them. False when reloading after a snapshot
     *        install, where the files on disk are newer than any checkpoint written before the install.
     */
    private void recoverInternal(boolean applyCheckpoint) throws IOException {
        logger.info("Starting message store recovery...");
        Map<String, List<Path>> segments = logManager.discoverSegments();
        long maxOffset = -1;

        Map<String, ConcurrentSkipListMap<Long, LogSegment>> allSegments = logManager.getAllSegments();

        long checkpoint = readFlushCheckpoint();
        if (applyCheckpoint && checkpoint >= 0) {
            truncateBeyondCheckpoint(allSegments, checkpoint);
        }

        for (Map.Entry<String, ConcurrentSkipListMap<Long, LogSegment>> entry : allSegments.entrySet()) {
            String topic = entry.getKey();
            
            for (LogSegment segment : entry.getValue().values()) {
                long position = 0;
                try {
                    long segmentSize = segment.getSize();
                    while (position < segmentSize) {
                        LogSegment.Record record = segment.readRecord(position);
                        StoredMessage message = record.message();
                        long offset = message.getOffset();
                        
                        indexMessage(topic, offset, position);
                        addToCache(topic, message);
                        topicMessageCounts.computeIfAbsent(topic, k -> new AtomicLong()).incrementAndGet();
                        if (stampTable != null && message.getProducerId() != 0) {
                            stampTable.recordApplied(message.getProducerId(), topic, message.getSequence(), offset, offset);
                        }
                        
                        AtomicLong head = topicHeadOffsets.computeIfAbsent(topic, k -> new AtomicLong(-1));
                        if (offset > head.get()) {
                            head.set(offset);
                        }
                        
                        if (offset > maxOffset) {
                            maxOffset = offset;
                        }
                        
                        if (message.getRaftIndex() > lastAppliedRaftIndex.get()) {
                            lastAppliedRaftIndex.set(message.getRaftIndex());
                        }
                        
                        position = record.nextPosition();
                    }
                } catch (CorruptRecordException cre) {
                    logger.warn("Corruption detected in topic {} segment {} at position {}. Truncating: {}", topic, segment.getFilePath(), position, cre.getMessage());
                    try {
                        segment.truncate(position);
                    } catch (IOException truncateEx) {
                        logger.error("Failed to truncate segment {}", segment.getFilePath(), truncateEx);
                        throw truncateEx;
                    }
                }
            }
        }
        recoverPartialAtomicBatch(maxOffset);

        globalOffset.set(maxOffset + 1);
        logger.info("Recovery complete. Global offset set to {}", globalOffset.get());
    }

    private static final String FLUSH_CHECKPOINT_FILE = ".flush-checkpoint";
    private final Object checkpointLock = new Object();

    /**
     * Flush every segment to disk, then record that all state applied through {@code raftIndex} is durable.
     * The caller must already have made its other applied state (consumer offsets) durable, and must only
     * pass an index whose entries have been completely applied.
     *
     * After a crash, recovery discards message records beyond the checkpoint (some of them may be missing or
     * out of order on disk) and Raft replays from the checkpoint, so the Raft log must keep every entry past
     * the checkpoint. That is why compaction only ever goes up to a checkpoint it has just written.
     */
    public void flushAndCheckpoint(long raftIndex) throws IOException {
        logManager.forceFlush();
        if (raftIndex < 0) return;
        synchronized (checkpointLock) {
            if (raftIndex <= readFlushCheckpoint()) return;
            Path file = Paths.get(config.getDataDir()).resolve(FLUSH_CHECKPOINT_FILE);
            Path tmp = file.resolveSibling(FLUSH_CHECKPOINT_FILE + ".tmp");
            try (java.nio.channels.FileChannel ch = java.nio.channels.FileChannel.open(tmp,
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.TRUNCATE_EXISTING,
                    java.nio.file.StandardOpenOption.WRITE)) {
                ch.write(java.nio.ByteBuffer.wrap(Long.toString(raftIndex).getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                ch.force(true);
            }
            Files.move(tmp, file, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
    }

    /** The durable flush checkpoint, or -1 if none has been written (new or pre-checkpoint data dir). */
    public long getFlushCheckpoint() {
        return readFlushCheckpoint();
    }

    private long readFlushCheckpoint() {
        Path file = Paths.get(config.getDataDir()).resolve(FLUSH_CHECKPOINT_FILE);
        try {
            if (!Files.exists(file)) return -1;
            return Long.parseLong(Files.readString(file).trim());
        } catch (IOException | NumberFormatException e) {
            logger.warn("Ignoring unreadable flush checkpoint {}: {}", file, e.toString());
            return -1;
        }
    }

    /**
     * Drop every message record applied after the checkpoint. Within a topic records are written in Raft
     * order, so the first record past the checkpoint marks where the possibly-incomplete tail begins.
     */
    private void truncateBeyondCheckpoint(Map<String, ConcurrentSkipListMap<Long, LogSegment>> allSegments, long checkpoint) {
        int truncated = 0;
        for (Map.Entry<String, ConcurrentSkipListMap<Long, LogSegment>> entry : allSegments.entrySet()) {
            for (LogSegment segment : entry.getValue().values()) {
                try {
                    long position = 0;
                    long size = segment.getSize();
                    while (position < size) {
                        LogSegment.Record record = segment.readRecord(position);
                        if (record.message().getRaftIndex() > checkpoint) {
                            logger.warn("Truncating {} at {}: records past flush checkpoint {} are replayed from the raft log",
                                    segment.getFilePath().getFileName(), position, checkpoint);
                            segment.truncate(position);
                            truncated++;
                            break;
                        }
                        position = record.nextPosition();
                    }
                } catch (CorruptRecordException e) {
                    // The regular recovery scan truncates at the corrupt record.
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            }
        }
        if (truncated > 0) {
            cleanupAllAtomicDoneMarkers();
        }
    }

    /**
     * Detect and recover from a partially-applied atomic batch.
     * @param maxOffset the highest offset discovered during segment scanning
     */
    private void recoverPartialAtomicBatch(long maxOffset) {
        long highestRaftIndex = lastAppliedRaftIndex.get();
        if (highestRaftIndex < 0) {
            cleanupAllAtomicDoneMarkers();
            return;
        }

        Path dataPath = Paths.get(config.getDataDir());
        Path markerFile = dataPath.resolve(".atomic-done-" + highestRaftIndex);
        Path pendingFile = dataPath.resolve(".atomic-pending-" + highestRaftIndex);

        // Only a batch that was started and not finished is partial. Anything else at the highest index is an
        // ordinary entry that was fully applied, and truncating it would lose it if Raft had already compacted
        // the entry out of its log.
        if (Files.exists(markerFile) || !Files.exists(pendingFile)) {
            cleanupAllAtomicDoneMarkers();
            return;
        }
        Map<String, ConcurrentSkipListMap<Long, LogSegment>> allSegments = logManager.getAllSegments();
        boolean foundPartial = false;
        List<String> affectedTopics = new ArrayList<>();

        for (Map.Entry<String, ConcurrentSkipListMap<Long, LogSegment>> entry : allSegments.entrySet()) {
            String topic = entry.getKey();
            for (LogSegment segment : entry.getValue().values()) {
                try {
                    long position = 0;
                    long segmentSize = segment.getSize();
                    while (position < segmentSize) {
                        LogSegment.Record record = segment.readRecord(position);
                        StoredMessage message = record.message();
                        if (message.getRaftIndex() == highestRaftIndex) {
                            foundPartial = true;
                            if (!affectedTopics.contains(topic)) {
                                affectedTopics.add(topic);
                            }
                            break;
                        }
                        position = record.nextPosition();
                    }
                } catch (Exception e) {
                    logger.warn("Error scanning segment {} during partial apply check", segment.getFilePath(), e);
                }
            }
        }
        if (!foundPartial) {
            cleanupAllAtomicDoneMarkers();
            return;
        }
        logger.warn("Partial atomic batch detected at raftIndex {}. Truncating affected topics: {}",
                highestRaftIndex, affectedTopics);
        long newMaxOffset = -1;
        long newMaxRaftIndex = -1;

        for (Map.Entry<String, ConcurrentSkipListMap<Long, LogSegment>> entry : allSegments.entrySet()) {
            String topic = entry.getKey();
            for (LogSegment segment : entry.getValue().values()) {
                try {
                    long position = 0;
                    long segmentSize = segment.getSize();
                    long truncateAt = -1;

                    while (position < segmentSize) {
                        LogSegment.Record record = segment.readRecord(position);
                        StoredMessage message = record.message();
                        if (message.getRaftIndex() == highestRaftIndex) {
                            truncateAt = position;
                            break;
                        }
                        if (message.getOffset() > newMaxOffset) {
                            newMaxOffset = message.getOffset();
                        }
                        if (message.getRaftIndex() > newMaxRaftIndex) {
                            newMaxRaftIndex = message.getRaftIndex();
                        }
                        position = record.nextPosition();
                    }

                    if (truncateAt >= 0) {
                        logger.info("Truncating segment {} for topic {} at position {} (removing raftIndex {} messages)",
                                segment.getFilePath().getFileName(), topic, truncateAt, highestRaftIndex);
                        segment.truncate(truncateAt);
                    } else {
                        position = 0;
                        segmentSize = segment.getSize();
                        while (position < segmentSize) {
                            LogSegment.Record record = segment.readRecord(position);
                        StoredMessage message = record.message();
                            if (message.getOffset() > newMaxOffset) {
                                newMaxOffset = message.getOffset();
                            }
                            if (message.getRaftIndex() > newMaxRaftIndex) {
                                newMaxRaftIndex = message.getRaftIndex();
                            }
                            position = record.nextPosition();
                        }
                    }
                } catch (Exception e) {
                    logger.error("Error during partial batch truncation for topic {}", topic, e);
                }
            }
        }
        topicIndex.clear();
        topicMessageCounts.clear();
        topicHeadOffsets.clear();
        messageCache.clear();

        for (Map.Entry<String, ConcurrentSkipListMap<Long, LogSegment>> entry : allSegments.entrySet()) {
            String topic = entry.getKey();
            for (LogSegment segment : entry.getValue().values()) {
                try {
                    long position = 0;
                    long segmentSize = segment.getSize();
                    while (position < segmentSize) {
                        LogSegment.Record record = segment.readRecord(position);
                        StoredMessage message = record.message();
                        indexMessage(topic, message.getOffset(), position);
                        addToCache(topic, message);
                        topicMessageCounts.computeIfAbsent(topic, k -> new AtomicLong()).incrementAndGet();
                        AtomicLong head = topicHeadOffsets.computeIfAbsent(topic, k -> new AtomicLong(-1));
                        if (message.getOffset() > head.get()) {
                            head.set(message.getOffset());
                        }
                        position = record.nextPosition();
                    }
                } catch (Exception e) {
                    logger.warn("Error re-scanning segment {} after truncation", segment.getFilePath(), e);
                }
            }
        }

        lastAppliedRaftIndex.set(newMaxRaftIndex);
        globalOffset.set(newMaxOffset + 1);

        logger.info("Partial atomic batch recovery complete. lastAppliedRaftIndex decremented to {}, globalOffset set to {}",
                newMaxRaftIndex, globalOffset.get());

        cleanupAllAtomicDoneMarkers();
    }

    /**
     * Write a completion marker file for a successfully applied atomic batch.
     */
    private void writeAtomicDoneMarker(long raftIndex) {
        writeMarker(".atomic-done-", raftIndex);
    }

    /** Written (and made durable) before an atomic batch touches any segment; see recoverPartialAtomicBatch. */
    private void writeAtomicPendingMarker(long raftIndex) {
        writeMarker(".atomic-pending-", raftIndex);
    }

    private void writeMarker(String prefix, long raftIndex) {
        if (raftIndex < 0) {
            return;
        }
        Path markerFile = Paths.get(config.getDataDir()).resolve(prefix + raftIndex);
        try {
            Files.deleteIfExists(markerFile);
            Files.createFile(markerFile);
            try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(
                    markerFile.getParent(), java.nio.file.StandardOpenOption.READ)) {
                channel.force(true);
            } catch (IOException e) {
                logger.warn("Failed to fsync directory after writing completion marker for raftIndex {}", raftIndex, e);
            }
        } catch (IOException e) {
            logger.error("Failed to write atomic completion marker for raftIndex {}", raftIndex, e);
        }
    }


    private void cleanupAtomicDoneMarkers(long currentRaftIndex) {
        Path dataPath = Paths.get(config.getDataDir());
        try (java.util.stream.Stream<Path> files = Files.list(dataPath)) {
            files.filter(p -> p.getFileName().toString().startsWith(".atomic-done-") || p.getFileName().toString().startsWith(".atomic-pending-"))
                 .forEach(p -> {
                     try {
                         String name = p.getFileName().toString();
                         long markerIndex = Long.parseLong(name.substring(name.lastIndexOf('-') + 1));
                         if (markerIndex < currentRaftIndex) {
                             Files.deleteIfExists(p);
                         }
                     } catch (NumberFormatException | IOException e) {
                         logger.warn("Failed to clean up marker file: {}", p.getFileName(), e);
                     }
                 });
        } catch (IOException e) {
            logger.warn("Failed to list marker files for cleanup", e);
        }
    }

    private void cleanupAllAtomicDoneMarkers() {
        Path dataPath = Paths.get(config.getDataDir());
        try (java.util.stream.Stream<Path> files = Files.list(dataPath)) {
            files.filter(p -> p.getFileName().toString().startsWith(".atomic-done-") || p.getFileName().toString().startsWith(".atomic-pending-"))
                 .forEach(p -> {
                     try {
                         Files.deleteIfExists(p);
                     } catch (IOException e) {
                         logger.warn("Failed to delete marker file: {}", p.getFileName(), e);
                     }
                 });
        } catch (IOException e) {
            logger.warn("Failed to list marker files for cleanup", e);
        }
    }

    /**
     * Completely clear in-memory state and close file handles, then rebuild from disk.
     * Used after installing a Raft snapshot.
     */
    public void reload() throws IOException {
        lockForSnapshot(() -> {
            logger.info("Reloading MessageStore state from disk...");
            topicIndex.clear();
            topicMessageCounts.clear();
            topicHeadOffsets.clear();
            messageCache.clear();
            topicLocks.clear();
            
            try {
                logManager.close();
                recoverInternal(false);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
    }

    public void reconcileWithManifest(Map<String, Long> fileManifest) throws IOException {
        lockForSnapshot(() -> {
            try {
                logManager.reconcileWithManifest(fileManifest);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
    }

    private void indexMessage(String topic, long offset, long position) {
        // Offsets come from one counter shared by every topic, so "offset % N == 0" left a quiet topic with
        // almost no entries and forced linear scans. Index by distance in the segment file instead.
        ConcurrentSkipListMap<Long, Long> index = topicIndex.computeIfAbsent(topic, k -> new ConcurrentSkipListMap<>());
        Map.Entry<Long, Long> last = index.lastEntry();
        if (last == null || position == 0 || position < last.getValue()
                || position - last.getValue() >= INDEX_INTERVAL_BYTES) {
            index.put(offset, position);
            while (index.size() > MAX_INDEX_ENTRIES) {
                index.pollFirstEntry();
            }
        }
    }

    private void addToCache(String topic, StoredMessage message) {
        messageCache.computeIfAbsent(topic, k -> new BoundedMessageCache(MAX_CACHE_SIZE_PER_TOPIC))
                .add(message);
    }

    public long getLastAppliedRaftIndex() {
        return lastAppliedRaftIndex.get();
    }
    
    public long getNextOffset() {
        return globalOffset.get();
    }
    
    public long reserveOffsets(int count) {
        return globalOffset.getAndAdd(count);
    }

    public void updateGlobalOffset(long target) {
        long current;
        while ((current = globalOffset.get()) < target) {
            globalOffset.compareAndSet(current, target);
        }
    }

    public long append(String topic, byte[] payload, String key, long clientTimestamp, long raftIndex) {
        return append(topic, com.google.protobuf.ByteString.copyFrom(payload), key, clientTimestamp, raftIndex, -1L);
    }

    public long append(String topic, com.google.protobuf.ByteString payload, String key, long clientTimestamp, long raftIndex) {
        return append(topic, payload, key, clientTimestamp, raftIndex, -1L);
    }

    /**
     * Append a message to the specified topic.
     */
    public long append(String topic, com.google.protobuf.ByteString payload, String key, long clientTimestamp, long raftIndex, long predefinedBaseOffset) {
        return append(topic, payload, key, clientTimestamp, raftIndex, predefinedBaseOffset, 0, 0);
    }

    public long append(String topic, com.google.protobuf.ByteString payload, String key, long clientTimestamp, long raftIndex, long predefinedBaseOffset,
                       long producerId, long sequence) {
        long offset = predefinedBaseOffset >= 0 ? predefinedBaseOffset : globalOffset.getAndIncrement();
        if (predefinedBaseOffset >= 0) {
            updateGlobalOffset(predefinedBaseOffset + 1);
        }
        long storedAt = System.currentTimeMillis();

        StoredMessage.Builder builder = StoredMessage.newBuilder()
                .setOffset(offset)
                .setTopic(topic)
                .setPayload(payload)
                .setTimestamp(clientTimestamp)
                .setStoredAt(storedAt)
                .setRaftIndex(raftIndex)
                .setProducerId(producerId)
                .setSequence(sequence);

        if (key != null && !key.isEmpty()) {
            builder.setKey(key);
        }

        StoredMessage message = builder.build();

        java.util.concurrent.locks.ReentrantLock lock = topicLocks.computeIfAbsent(topic, k -> new java.util.concurrent.locks.ReentrantLock());
        lock.lock();
        try {
            long position;
            LogSegment segment = logManager.getOrCreateActiveSegment(topic);
            if (segment.getSize() >= config.getLogSegmentBytes()) {
                segment = logManager.rollNewSegment(topic, offset);
            }
            
            position = segment.append(message);

            indexMessage(topic, offset, position);

            addToCache(topic, message);
            topicMessageCounts.computeIfAbsent(topic, k -> new AtomicLong()).incrementAndGet();
            
            AtomicLong head = topicHeadOffsets.computeIfAbsent(topic, k -> new AtomicLong(-1));
            if (offset > head.get()) {
                head.set(offset);
            }

            logger.debug("Persisted and indexed message: topic={}, offset={}, position={}, segment={}", 
                    topic, offset, position, segment.getFilePath().getFileName());

        } catch (IOException e) {
            logger.error("Failed to persist message for topic {}", topic, e);
            throw new RuntimeException("Failed to persist message", e);
        } finally {
            lock.unlock();
        }
        synchronized (messageMonitor) {
            messageSignal.incrementAndGet();
            messageMonitor.notifyAll();
        }
        
        if (raftIndex > lastAppliedRaftIndex.get()) {
            lastAppliedRaftIndex.set(raftIndex);
        }

        return offset;
    }

    /**
     * Append a batch of messages to the specified topic with True Group Commit.
     * Reserves a contiguous block of offsets atomically, writes all messages in one
     * disk operation with a single fsync, then updates RAM indexes and caches.
     *
     * @param topic     The target topic
     * @param entries   The batch entries (payload, key, timestamp)
     * @return The base offset (offset of the first message in the batch)
     */
    public long appendBatch(String topic, List<ProduceBatchRequest.BatchEntry> entries, long raftIndex) {
        return appendBatch(topic, entries, raftIndex, -1L);
    }

    public long appendBatch(String topic, List<ProduceBatchRequest.BatchEntry> entries, long raftIndex, long predefinedBaseOffset) {
        int batchSize = entries.size();
        if (batchSize == 0) {
            throw new IllegalArgumentException("Batch must contain at least one message");
        }

        long baseOffset = predefinedBaseOffset >= 0 ? predefinedBaseOffset : globalOffset.getAndAdd(batchSize);
        if (predefinedBaseOffset >= 0) {
            updateGlobalOffset(predefinedBaseOffset + batchSize);
        }
        long storedAt = System.currentTimeMillis();

        List<StoredMessage> messages = new ArrayList<>(batchSize);
        long currentOffset = baseOffset;
        for (var entry : entries) {
            StoredMessage.Builder builder = StoredMessage.newBuilder()
                    .setOffset(currentOffset++)
                    .setTopic(topic)
                    .setPayload(entry.getPayload())
                    .setTimestamp(entry.getClientTimestamp())
                    .setStoredAt(storedAt)
                    .setRaftIndex(raftIndex)
                    .setProducerId(entry.getProducerId())
                    .setSequence(entry.getSequence());

            if (entry.hasKey()) {
                builder.setKey(entry.getKey());
            }

            messages.add(builder.build());
        }

        ReentrantLock lock = topicLocks.computeIfAbsent(topic, k -> new ReentrantLock());
        lock.lock();
        try {
            List<Long> positions;
            LogSegment segment = logManager.getOrCreateActiveSegment(topic);

            if (segment.getSize() >= config.getLogSegmentBytes()) {
                segment = logManager.rollNewSegment(topic, baseOffset);
            }

            positions = segment.appendBatch(messages);

            AtomicLong counter = topicMessageCounts.computeIfAbsent(topic, k -> new AtomicLong());
            AtomicLong head = topicHeadOffsets.computeIfAbsent(topic, k -> new AtomicLong(-1));
            for (int i = 0; i < messages.size(); i++) {
                StoredMessage msg = messages.get(i);
                indexMessage(topic, msg.getOffset(), positions.get(i));
                addToCache(topic, msg);
                counter.incrementAndGet();
                if (msg.getOffset() > head.get()) {
                    head.set(msg.getOffset());
                }
            }

            logger.debug("Batch persisted: topic={}, baseOffset={}, count={}", topic, baseOffset, batchSize);

        } catch (IOException e) {
            logger.error("Failed to persist batch for topic {}", topic, e);
            throw new RuntimeException("Failed to persist batch", e);
        } finally {
            lock.unlock();
        }

        synchronized (messageMonitor) {
            messageSignal.incrementAndGet();
            messageMonitor.notifyAll();
        }
        
        if (raftIndex > lastAppliedRaftIndex.get()) {
            lastAppliedRaftIndex.set(raftIndex);
        }

        return baseOffset;
    }

    /**
     * Atomically appends messages to multiple topics in a single operation.
     * Either all topic writes succeed, or none are visible.
     * Returns a map of topic -> base offset for each slice.
     */
    public Map<String, Long> appendAtomicBatch(List<AtomicBatchTopicSlice> slices, long raftIndex) {
        return appendAtomicBatch(slices, raftIndex, -1L);
    }

    public Map<String, Long> appendAtomicBatch(List<AtomicBatchTopicSlice> slices, long raftIndex, long predefinedBaseOffset) {
        if (slices.isEmpty()) {
            return Collections.emptyMap();
        }

        int totalMessages = slices.stream().mapToInt(AtomicBatchTopicSlice::getEntriesCount).sum();
        if (totalMessages == 0) {
            return Collections.emptyMap();
        }

        // Reject an invalid slice before anything is written: an atomic batch must never be partially applied.
        for (var slice : slices) {
            LogManager.validateTopicName(slice.getTopic());
        }

        long baseOffset = predefinedBaseOffset >= 0 ? predefinedBaseOffset : globalOffset.getAndAdd(totalMessages);
        if (predefinedBaseOffset >= 0) {
            updateGlobalOffset(predefinedBaseOffset + totalMessages);
        }
        long storedAt = System.currentTimeMillis();

        Map<String, Long> topicBaseOffsets = new LinkedHashMap<>();
        Map<String, List<StoredMessage>> topicMessages = new LinkedHashMap<>();

        long currentOffset = baseOffset;
        for (var slice : slices) {
            String topic = slice.getTopic();
            long topicBase = currentOffset;
            topicBaseOffsets.putIfAbsent(topic, topicBase);

            List<StoredMessage> messages = topicMessages.computeIfAbsent(topic, k -> new ArrayList<>());
            for (var entry : slice.getEntriesList()) {
                StoredMessage.Builder builder = StoredMessage.newBuilder()
                        .setOffset(currentOffset++)
                        .setTopic(topic)
                        .setPayload(entry.getPayload())
                        .setTimestamp(entry.getClientTimestamp())
                        .setStoredAt(storedAt)
                        .setRaftIndex(raftIndex)
                        .setProducerId(entry.getProducerId())
                        .setSequence(entry.getSequence());

                if (entry.hasKey()) {
                    builder.setKey(entry.getKey());
                }
                messages.add(builder.build());
            }
        }

        for (List<StoredMessage> msgs : topicMessages.values()) {
            for (StoredMessage m : msgs) {
                if (m.getSerializedSize() > LogSegment.MAX_MESSAGE_SIZE) {
                    throw new IllegalArgumentException("Message size " + m.getSerializedSize()
                            + " bytes exceeds maximum allowed size " + LogSegment.MAX_MESSAGE_SIZE + " bytes");
                }
            }
        }

        List<String> sortedTopics = new ArrayList<>(topicMessages.keySet());
        Collections.sort(sortedTopics);
        List<ReentrantLock> acquiredLocks = new ArrayList<>();
        for (String t : sortedTopics) {
            ReentrantLock tLock = topicLocks.computeIfAbsent(t, k -> new ReentrantLock());
            tLock.lock();
            acquiredLocks.add(tLock);
        }

        writeAtomicPendingMarker(raftIndex);
        try {
            for (var entry : topicMessages.entrySet()) {
                String topic = entry.getKey();
                List<StoredMessage> messages = entry.getValue();
                
                List<Long> positions;
                LogSegment segment = logManager.getOrCreateActiveSegment(topic);
                if (segment.getSize() >= config.getLogSegmentBytes()) {
                    segment = logManager.rollNewSegment(topic, topicBaseOffsets.get(topic));
                }
                positions = segment.appendBatch(messages);

                for (int i = 0; i < messages.size(); i++) {
                    StoredMessage msg = messages.get(i);
                    indexMessage(topic, msg.getOffset(), positions.get(i));
                }
                logger.debug("Atomic batch slice persisted: topic={}, baseOffset={}, count={}", topic, topicBaseOffsets.get(topic), messages.size());
            }
        } catch (IOException e) {
            logger.error("Failed to persist atomic batch", e);
            throw new RuntimeException("Failed to persist atomic batch", e);
        } finally {
            for (int i = acquiredLocks.size() - 1; i >= 0; i--) {
                acquiredLocks.get(i).unlock();
            }
        }
        writeAtomicDoneMarker(raftIndex);
        for (var entry : topicMessages.entrySet()) {
            String topic = entry.getKey();
            List<StoredMessage> messages = entry.getValue();
            AtomicLong counter = topicMessageCounts.computeIfAbsent(topic, k -> new AtomicLong());
            AtomicLong head = topicHeadOffsets.computeIfAbsent(topic, k -> new AtomicLong(-1));
            
            for (StoredMessage msg : messages) {
                addToCache(topic, msg);
            }
            counter.addAndGet(messages.size());
            
            if (!messages.isEmpty()) {
                long maxOffset = messages.get(messages.size() - 1).getOffset();
                head.updateAndGet(current -> Math.max(current, maxOffset));
            }
        }

        cleanupAtomicDoneMarkers(raftIndex);

        synchronized (messageMonitor) {
            messageSignal.incrementAndGet();
            messageMonitor.notifyAll();
        }
        
        if (raftIndex > lastAppliedRaftIndex.get()) {
            lastAppliedRaftIndex.set(raftIndex);
        }

        return topicBaseOffsets;
    }

    /**
     * Lock the store exclusively to safely take a snapshot of the log segments.
     */
    public void lockForSnapshot(Runnable task) {
        List<String> sortedTopics = new ArrayList<>(topicLocks.keySet());
        Collections.sort(sortedTopics);
        
        List<ReentrantLock> acquired = new ArrayList<>();
        for (String t : sortedTopics) {
            ReentrantLock lock = topicLocks.get(t);
            if (lock != null) {
                lock.lock();
                acquired.add(lock);
            }
        }
        
        try {
            task.run();
        } finally {
            for (int i = acquired.size() - 1; i >= 0; i--) {
                acquired.get(i).unlock();
            }
        }
    }

    /**
     * Get the first offset for a topic whose timestamp is >= targetTimestamp.
     */
    public long findOffsetByTimestamp(String topic, long targetTimestamp) {
        try {
            return logManager.findOffsetByTimestamp(topic, targetTimestamp);
        } catch (IOException e) {
            logger.error("Error searching for timestamp {} in topic {}", targetTimestamp, topic, e);
            return -1;
        }
    }

    /**
     * Get a message by topic and offset.
     */
    public StoredMessage getMessage(String topic, long offset) {
        AtomicLong headRef = topicHeadOffsets.get(topic);
        long head = headRef != null ? headRef.get() : -1L;
        if (offset > head) {
            return null;
        }

        BoundedMessageCache cache = messageCache.get(topic);
        if (cache != null) {
            StoredMessage msg = cache.get(offset);
            if (msg != null) return msg;
        }

        ConcurrentSkipListMap<Long, Long> index = topicIndex.get(topic);
        LogSegment segment = logManager.getSegmentForOffset(topic, offset);
        
        if (segment != null) {
            try {
                long startPosition = 0;
                if (index != null) {
                    java.util.Map.Entry<Long, Long> floorEntry = index.floorEntry(offset);
                    if (floorEntry != null && floorEntry.getKey() >= segment.getBaseOffset()) {
                        startPosition = floorEntry.getValue();
                    }
                }
                
                long segmentSize = segment.getSize();
                long position = startPosition;

                while (position < segmentSize) {
                    LogSegment.Record record = segment.readRecord(position);
                        StoredMessage message = record.message();
                    if (message.getOffset() == offset) {
                        return message;
                    }
                    if (message.getOffset() > offset) {
                        break;
                    }
                    position = record.nextPosition();
                }
            } catch (IOException e) {
                logger.error("Error reading message from disk: topic={}, offset={}", topic, offset, e);
            }
        }

        return null;
    }

    /**
     * Get messages from a topic starting at the given offset.
     * First tries the in-memory cache, then falls back to disk if needed.
     */
    public List<StoredMessage> getMessages(String topic, long fromOffset, int maxCount) {
        if (maxCount <= 0) {
            return Collections.emptyList();
        }

        AtomicLong headRef = topicHeadOffsets.get(topic);
        long head = headRef != null ? headRef.get() : -1L;
        if (fromOffset > head) {
            return Collections.emptyList();
        }
        
        List<StoredMessage> cachedMessages = Collections.emptyList();
        BoundedMessageCache cache = messageCache.get(topic);
        if (cache != null) {
            cachedMessages = cache.getMessagesFrom(fromOffset, maxCount);
            cachedMessages.removeIf(m -> m.getOffset() > head);
            if (cachedMessages.size() >= maxCount) {
                return cachedMessages;
            }
        }
        
        ConcurrentSkipListMap<Long, Long> index = topicIndex.get(topic);
        
        List<StoredMessage> diskResult = new ArrayList<>();
        long currentOffset = fromOffset;
        LogSegment lastSegment = null;
        
        while (diskResult.size() < maxCount) {
            LogSegment found = logManager.getSegmentForOffset(topic, currentOffset);
            LogSegment segment = (found != null && found != lastSegment) ? found : null;
            
            if (segment == null) {
                if (infinityLogResolver != null) {
                    // Archived data can only be missing before the first local segment, or in a gap between
                    // local segments. Once the last local segment is exhausted nothing follows it, so asking
                    // the archive then would only find (and re-download) older segments.
                    boolean gapPossible = found == null
                            || logManager.getAllSegments().get(topic).higherEntry(currentOffset) != null;
                    if (gapPossible) {
                        try {
                            LogSegment resolved = infinityLogResolver.resolveMissingSegment(topic, currentOffset);
                            // A segment that is already behind us would make no progress.
                            if (resolved != null && resolved != lastSegment
                                    && (lastSegment == null || resolved.getBaseOffset() > lastSegment.getBaseOffset())) {
                                segment = resolved;
                            }
                        } catch (ArchiveUnavailableException e) {
                            // The data exists but cannot be fetched right now. Skipping to the next local segment
                            // would silently drop it, so return what was read and let the consumer ask again.
                            logger.warn("Archive unavailable while reading topic {} at offset {}: {}",
                                    topic, currentOffset, e.getMessage());
                            break;
                        }
                    }
                }
                
                if (segment == null) {
                    ConcurrentSkipListMap<Long, LogSegment> allTopicSegments = logManager.getAllSegments().get(topic);
                    if (allTopicSegments != null) {
                        java.util.Map.Entry<Long, LogSegment> higherEntry = allTopicSegments.higherEntry(currentOffset);
                        if (higherEntry != null) {
                            segment = higherEntry.getValue();
                            currentOffset = segment.getBaseOffset();
                        } else {
                            break; 
                        }
                    } else {
                        break;
                    }
                }
            }
            
            long startPosition = 0;
            if (index != null) {
                Map.Entry<Long, Long> floorEntry = index.floorEntry(currentOffset);
                if (floorEntry != null && floorEntry.getKey() >= segment.getBaseOffset()) {
                    startPosition = floorEntry.getValue();
                }
            }
            
            try {
                long segmentSize = segment.getSize();
                long position = startPosition;
                
                while (position < segmentSize && diskResult.size() < maxCount) {
                    LogSegment.Record record = segment.readRecord(position);
                        StoredMessage message = record.message();
                    if (message.getOffset() > head) {
                        break; // Stop reading beyond head
                    }
                    if (message.getOffset() >= currentOffset) {
                        diskResult.add(message);
                        currentOffset = message.getOffset() + 1;
                    }
                    position = record.nextPosition();
                }
                
                lastSegment = segment;
            } catch (IOException e) {
                logger.warn("Error reading messages from disk for topic {} segment {}: {}", topic, segment.getFilePath(), e.getMessage());
                break;
            }
        }
        
        if (cachedMessages.isEmpty()) {
            return diskResult;
        }
        
        Map<Long, StoredMessage> merged = new java.util.TreeMap<>();
        for (StoredMessage msg : diskResult) {
            merged.put(msg.getOffset(), msg);
        }
        for (StoredMessage msg : cachedMessages) {
            merged.put(msg.getOffset(), msg);
        }
        
        List<StoredMessage> result = new ArrayList<>(merged.values());
        if (result.size() > maxCount) {
            return result.subList(0, maxCount);
        }
        return result;
    }

    /**
     * Where a run of a topic's messages starts and ends, found without reading the messages themselves.
     * {@code supported == false} means the answer cannot be given from local files (for example the data is
     * archived to tiered storage) and the caller must use {@link #getMessages} instead.
     */
    public record RangePeek(boolean supported, long firstOffset, long lastOffset, int count) {
        static final RangePeek UNSUPPORTED = new RangePeek(false, -1, -1, 0);
        static final RangePeek EMPTY = new RangePeek(true, -1, -1, 0);
        public long endExclusive() { return lastOffset + 1; }
    }

    /**
     * Finds the next up to {@code maxCount} messages of {@code topic} with offsets in
     * [{@code fromOffset}, {@code maxOffset}], reading only record headers. Offsets are global across topics, so
     * the range of N messages cannot be worked out arithmetically; this is the cheap way to find where it ends.
     */
    public RangePeek peekRange(String topic, long fromOffset, long maxOffset, int maxCount) {
        if (maxCount <= 0) {
            return RangePeek.EMPTY;
        }
        if (infinityLogResolver != null) {
            // With tiered storage, older data may be in the archive and gaps between local segments may hide
            // archived segments; only the normal read path knows how to fetch them.
            return RangePeek.UNSUPPORTED;
        }
        AtomicLong headRef = topicHeadOffsets.get(topic);
        long head = headRef != null ? headRef.get() : -1L;
        long upper = Math.min(head, maxOffset);
        if (fromOffset > upper) {
            return RangePeek.EMPTY;
        }

        ConcurrentSkipListMap<Long, Long> index = topicIndex.get(topic);
        long currentOffset = fromOffset;
        long first = -1;
        long last = -1;
        int count = 0;
        LogSegment lastSegment = null;

        while (count < maxCount) {
            LogSegment found = logManager.getSegmentForOffset(topic, currentOffset);
            LogSegment segment = (found != null && found != lastSegment) ? found : null;
            if (segment == null) {
                ConcurrentSkipListMap<Long, LogSegment> allTopicSegments = logManager.getAllSegments().get(topic);
                java.util.Map.Entry<Long, LogSegment> higherEntry =
                        allTopicSegments != null ? allTopicSegments.higherEntry(currentOffset) : null;
                if (higherEntry == null) {
                    break;
                }
                segment = higherEntry.getValue();
                currentOffset = segment.getBaseOffset();
            }

            long startPosition = 0;
            if (index != null) {
                Map.Entry<Long, Long> floorEntry = index.floorEntry(currentOffset);
                if (floorEntry != null && floorEntry.getKey() >= segment.getBaseOffset()) {
                    startPosition = floorEntry.getValue();
                }
            }

            try {
                long[] offsets = segment.peekOffsets(startPosition, currentOffset, upper, maxCount - count);
                for (long o : offsets) {
                    if (first < 0) first = o;
                    last = o;
                    count++;
                }
                if (offsets.length > 0) {
                    currentOffset = last + 1;
                }
                lastSegment = segment;
            } catch (IOException e) {
                logger.warn("Error peeking offsets for topic {} segment {}: {}", topic, segment.getFilePath(), e.getMessage());
                return RangePeek.UNSUPPORTED;
            }
        }
        return count == 0 ? RangePeek.EMPTY : new RangePeek(true, first, last, count);
    }

    /**
     * Wait for messages to arrive on a topic, blocking until messages are available
     * or the timeout expires. 
     * @param topic       the topic to wait for messages on
     * @param fromOffset  starting offset
     * @param maxCount    maximum messages to return
     * @param timeoutMs   maximum time to wait (0 = return immediately)
     * @return messages found
     */
    public List<StoredMessage> waitForMessages(String topic, long fromOffset, int maxCount, long timeoutMs) {
        if (maxCount <= 0) {
            return Collections.emptyList();
        }
        
        // Capture the signal BEFORE the first read: a message appended between the read and the capture
        // would otherwise go unnoticed until the full timeout elapsed.
        long observedSignal = messageSignal.get();
        List<StoredMessage> messages = getMessages(topic, fromOffset, maxCount);
        if (!messages.isEmpty() || timeoutMs <= 0) {
            return messages;
        }

        long deadline = System.currentTimeMillis() + timeoutMs;
        synchronized (messageMonitor) {
            while (messages.isEmpty()) {
                long currentSignal = messageSignal.get();
                if (currentSignal != observedSignal) {
                    observedSignal = currentSignal;
                    messages = getMessages(topic, fromOffset, maxCount);
                    continue;
                }

                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) break;
                try {
                    messageMonitor.wait(remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                messages = getMessages(topic, fromOffset, maxCount);
            }
        }
        return messages;
    }

    public long getCurrentOffset() {
        return globalOffset.get();
    }

    public int getMessageCount(String topic) {
        AtomicLong count = topicMessageCounts.get(topic);
        return count == null ? 0 : count.intValue();
    }

    public long getHeadOffset(String topic) {
        AtomicLong head = topicHeadOffsets.get(topic);
        return head == null ? -1 : head.get();
    }

    public List<String> getTopics() {
        return new ArrayList<>(topicMessageCounts.keySet());
    }

    public int getTopicCount() {
        return topicMessageCounts.size();
    }

    /**
     * Get the highest offset for each topic.
     * Used for Tier 2 Incremental Sync to report follower state to the leader.
     * @return Map of topic name to its max offset
     */
    public Map<String, Long> getTopicMaxOffsets() {
        Map<String, Long> maxOffsets = new java.util.HashMap<>();
        for (Map.Entry<String, AtomicLong> entry : topicHeadOffsets.entrySet()) {
            maxOffsets.put(entry.getKey(), entry.getValue().get());
        }
        return maxOffsets;
    }

    /**
     * Get paths of segments that contain offsets greater than the provided offset.
     * Used for Tier 2 Incremental Sync.
     */
    public List<Path> getSegmentsForSync(String topic, long followerOffset) {
        ConcurrentSkipListMap<Long, LogSegment> segments = logManager.getAllSegments().get(topic);
        if (segments == null) return Collections.emptyList();

        List<Path> paths = new ArrayList<>();
        Map.Entry<Long, LogSegment> floorEntry = segments.floorEntry(followerOffset);
        if (floorEntry != null) {
            paths.add(floorEntry.getValue().getFilePath());
            for (LogSegment seg : segments.tailMap(floorEntry.getKey(), false).values()) {
                paths.add(seg.getFilePath());
            }
        } else {
            for (LogSegment seg : segments.values()) {
                paths.add(seg.getFilePath());
            }
        }
        return paths;
    }


    public long getCachedMessageCount() {
        long total = 0;
        for (BoundedMessageCache cache : messageCache.values()) {
            total += cache.size();
        }
        return total;
    }

    public void clear() {
        topicIndex.clear();
        topicMessageCounts.clear();
        topicHeadOffsets.clear();
        messageCache.clear();
        globalOffset.set(0);
        logger.info("Message store memory state cleared");
    }

    public void forceFlush() throws IOException {
        logManager.forceFlush();
    }

    public void close() throws IOException {
        if (cleanerScheduler != null) {
            cleanerScheduler.shutdown();
            try {
                if (!cleanerScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    cleanerScheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                cleanerScheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        if (s3Client != null) {
            s3Client.close();
        }
    }

    /**
     * Makes sure the segment is in the archive, uploading it while it is still served locally (taking it out of the
     * map first would leave its offsets unreadable for the whole upload: readers would find nothing locally and
     * nothing in the archive yet, and skip ahead past messages that exist).
     *
     * <p>All nodes archive to the same key, since they hold identical segments. An object that is already there with
     * the same size is another node's upload and is left alone; one with a different size is never overwritten.
     *
     * @return true if the archive holds this segment and the local copy may be deleted
     */
    private boolean archiveSegment(String topic, LogSegment segment) throws IOException {
        String key = "archive/shared/" + topic + "/" + segment.getFilePath().getFileName().toString();
        long size = segment.getSize();

        Long archivedSize = null;
        try {
            archivedSize = s3Client.headObject(HeadObjectRequest.builder()
                    .bucket(config.getS3ArchiveBucket()).key(key).build()).contentLength();
        } catch (S3Exception e) {
            if (e.statusCode() != 404) {
                throw e;
            }
        }

        if (archivedSize != null) {
            if (archivedSize == size) {
                logger.debug("Segment {} is already archived as {}", segment.getFilePath(), key);
                infinityLogResolver.noteArchived(topic, segment.getBaseOffset());
                return true;
            }
            logger.error("Archive object {} has {} bytes but local segment {} has {}; not overwriting it and keeping "
                    + "the local copy", key, archivedSize, segment.getFilePath(), size);
            return false;
        }

        logger.info("Uploading segment {} to S3 bucket {}", segment.getFilePath(), config.getS3ArchiveBucket());
        s3Client.putObject(
            PutObjectRequest.builder()
                .bucket(config.getS3ArchiveBucket())
                .key(key)
                .build(),
            segment.getFilePath()
        );
        logger.info("Successfully uploaded segment to S3: {}", key);
        infinityLogResolver.noteArchived(topic, segment.getBaseOffset());
        return true;
    }

    void cleanupOldSegments() {
        long retentionMs = config.getLogRetentionMs();
        if (retentionMs <= 0) return;

        long cutoffTime = System.currentTimeMillis() - retentionMs;
        Map<String, ConcurrentSkipListMap<Long, LogSegment>> allSegments = logManager.getAllSegments();

        for (Map.Entry<String, ConcurrentSkipListMap<Long, LogSegment>> entry : allSegments.entrySet()) {
            String topic = entry.getKey();
            ConcurrentSkipListMap<Long, LogSegment> segments = entry.getValue();
            
            if (segments.size() <= 1) continue;
            
            Long activeBaseOffset = segments.lastKey();
            
            List<Long> toDelete = new ArrayList<>();
            for (Map.Entry<Long, LogSegment> segEntry : segments.entrySet()) {
                long baseOffset = segEntry.getKey();
                if (baseOffset == activeBaseOffset) continue; 
                LogSegment segment = segEntry.getValue();
                try {
                    if (segment.getLastModified() < cutoffTime) {
                        toDelete.add(baseOffset);
                    }
                } catch (IOException e) {
                    logger.warn("Failed to check last modified time for segment {}", segment.getFilePath(), e);
                }
            }
            
            for (Long baseOffset : toDelete) {
                LogSegment segment = segments.get(baseOffset);
                if (segment == null) continue;
                boolean removed = false;
                try {
                    if (s3Client != null && !archiveSegment(topic, segment)) {
                        continue; // keep the local copy
                    }

                    removed = segments.remove(baseOffset, segment);
                    segment.delete();
                    ConcurrentSkipListMap<Long, Long> index = topicIndex.get(topic);
                    if (index != null) {
                        Long nextBaseOffset = segments.higherKey(baseOffset);
                        long endOffset = (nextBaseOffset != null) ? nextBaseOffset : Long.MAX_VALUE;
                        index.subMap(baseOffset, endOffset).clear();

                        BoundedMessageCache cache = messageCache.get(topic);
                        if (cache != null) {
                            cache.removeRange(baseOffset, endOffset);
                        }
                    }
                } catch (Exception e) {
                    // Not only IOException: an S3 upload failure is a RuntimeException. A segment that was
                    // already taken out of the map must go back, or reads for its offsets fail until restart.
                    logger.error("Failed to archive/delete old log segment {}", segment.getFilePath(), e);
                    if (removed) {
                        segments.put(baseOffset, segment);
                    }
                }
            }
        }
    }
        private static class BoundedMessageCache {
        private final int maxSize;
        private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
        private final LinkedHashMap<Long, StoredMessage> cache;

        public BoundedMessageCache(int maxSize) {
            this.maxSize = maxSize;
            this.cache = new LinkedHashMap<Long, StoredMessage>(maxSize, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<Long, StoredMessage> eldest) {
                    return size() > maxSize;
                }
            };
        }

        public void add(StoredMessage message) {
            lock.writeLock().lock();
            try {
                long offset = message.getOffset();
                cache.put(offset, message);
            } finally {
                lock.writeLock().unlock();
            }
        }

        public StoredMessage get(long offset) {
            lock.readLock().lock();
            try {
                return cache.get(offset);
            } finally {
                lock.readLock().unlock();
            }
        }

        public void removeRange(long fromOffset, long toOffset) {
            lock.writeLock().lock();
            try {
                cache.keySet().removeIf(k -> k >= fromOffset && k < toOffset);
            } finally {
                lock.writeLock().unlock();
            }
        }

        public List<StoredMessage> getMessagesFrom(long fromOffset, int maxCount) {
            lock.readLock().lock();
            try {
                if (!cache.containsKey(fromOffset)) {
                    return Collections.emptyList();
                }
                List<StoredMessage> result = new ArrayList<>();
                boolean found = false;
                for (Map.Entry<Long, StoredMessage> entry : cache.entrySet()) {
                    if (entry.getKey() == fromOffset) {
                        found = true;
                    }
                    if (found) {
                        result.add(entry.getValue());
                        if (result.size() >= maxCount) {
                            break;
                        }
                    }
                }
                return result;
            } finally {
                lock.readLock().unlock();
            }
        }

        public int size() {
            lock.readLock().lock();
            try {
                return cache.size();
            } finally {
                lock.readLock().unlock();
            }
        }
    }

}
