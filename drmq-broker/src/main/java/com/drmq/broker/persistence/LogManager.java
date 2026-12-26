package com.drmq.broker.persistence;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.BrokerMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Manages all log segments across different topics.
 * Handles directory structure and recovery on startup.
 */
public class LogManager implements AutoCloseable {
    private static final Logger logger = LoggerFactory.getLogger(LogManager.class);
    private static final String DEFAULT_DATA_DIR = "./data";
    private static final String LOG_FILE_SUFFIX = ".log";
    private static final Pattern TOPIC_NAME_PATTERN = Pattern.compile("^[A-Za-z0-9._-]+$");

    private final Path dataDir;
    private final BrokerConfig config;
    
    // topic -> (baseOffset -> LogSegment)
    private final Map<String, ConcurrentSkipListMap<Long, LogSegment>> topicSegments = new ConcurrentHashMap<>();

    public LogManager(BrokerConfig config) throws IOException {
        this.config = config;
        this.dataDir = Paths.get(config.getDataDir());
        if (!Files.exists(dataDir)) {
            Files.createDirectories(dataDir);
        }
        logger.info("LogManager initialized with data directory: {}", dataDir.toAbsolutePath());
    }

    public LogManager(String dataDirStr) throws IOException {
        this(new BrokerConfig(-1, dataDirStr));
    }

    public LogManager() throws IOException {
        this(DEFAULT_DATA_DIR);
    }

    /**
     * Get the active log segment for a topic (the one with the highest base offset).
     * If no segment exists, creates the first one starting at offset 0.
     */
    public LogSegment getOrCreateActiveSegment(String topic) throws IOException {
        validateTopic(topic);
        
        ConcurrentSkipListMap<Long, LogSegment> segments = topicSegments.computeIfAbsent(topic, k -> new ConcurrentSkipListMap<>());
        
        if (!segments.isEmpty()) {
            return segments.lastEntry().getValue();
        }
        
        synchronized (segments) {
            if (!segments.isEmpty()) {
                return segments.lastEntry().getValue();
            }
            
            Path topicDir = dataDir.resolve(topic);
            if (!Files.exists(topicDir)) {
                Files.createDirectories(topicDir);
            }
            Path logPath = topicDir.resolve(String.format("%020d" + LOG_FILE_SUFFIX, 0L));
            LogSegment segment = new LogSegment(logPath, config.isLogSegmentFsync());
            segments.put(0L, segment);
            BrokerMetrics.get().registerLogSegment(topic, segment);
            return segment;
        }
    }

    /**
     * Rolls over to a new log segment for a topic.
     */
    public LogSegment rollNewSegment(String topic, long baseOffset) throws IOException {
        validateTopic(topic);
        ConcurrentSkipListMap<Long, LogSegment> segments = topicSegments.get(topic);
        if (segments == null) {
            return getOrCreateActiveSegment(topic);
        }

        synchronized (segments) {
            if (!segments.isEmpty() && segments.lastKey() >= baseOffset) {
                return segments.lastEntry().getValue();
            }
            
            Path topicDir = dataDir.resolve(topic);
            Path logPath = topicDir.resolve(String.format("%020d" + LOG_FILE_SUFFIX, baseOffset));
            LogSegment segment = new LogSegment(logPath, config.isLogSegmentFsync());
            segments.put(baseOffset, segment);
            BrokerMetrics.get().registerLogSegment(topic, segment);
            logger.info("Rolled new log segment for topic {}: {}", topic, logPath.getFileName());
            return segment;
        }
    }

    /**
     * Get the segment that should contain the given offset.
     */
    public LogSegment getSegmentForOffset(String topic, long offset) {
        ConcurrentSkipListMap<Long, LogSegment> segments = topicSegments.get(topic);
        if (segments != null) {
            Map.Entry<Long, LogSegment> entry = segments.floorEntry(offset);
            if (entry != null) {
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * Finds the first offset across all segments for a topic with timestamp >= targetTimestamp.
     */
    public long findOffsetByTimestamp(String topic, long targetTimestamp) throws IOException {
        ConcurrentSkipListMap<Long, LogSegment> segments = topicSegments.get(topic);
        if (segments == null || segments.isEmpty()) {
            return -1;
        }

        LogSegment prevSegment = null;
        for (LogSegment segment : segments.values()) {
            try {
                com.drmq.protocol.StoredMessage firstMsg = segment.read(0);
                if (firstMsg != null) {
                    if (firstMsg.getTimestamp() >= targetTimestamp) {
                        if (prevSegment != null) {
                            long offset = prevSegment.findOffsetByTimestamp(targetTimestamp);
                            if (offset != -1) {
                                return offset;
                            }
                        }
                        return segment.findOffsetByTimestamp(targetTimestamp);
                    }
                }
            } catch (CorruptRecordException e) {
                logger.warn("Skipping corrupt segment in timestamp search: {}", segment.getFilePath());
                continue;
            }
            prevSegment = segment;
        }
        if (prevSegment != null) {
            return prevSegment.findOffsetByTimestamp(targetTimestamp);
        }
        
        return -1;
    }

    public Map<String, ConcurrentSkipListMap<Long, LogSegment>> getAllSegments() {
        return topicSegments;
    }

    /** Longest topic name accepted; keeps the directory name well under common 255-byte filesystem limits. */
    public static final int MAX_TOPIC_NAME_LENGTH = 200;

    /**
     * Returns why {@code topic} cannot be used as a topic name, or {@code null} if it is valid. This is the
     * single definition shared by the client-facing request checks and the storage layer, so a name that is
     * accepted at the edge can never be rejected later when the committed entry is applied.
     */
    public static String topicNameError(String topic) {
        if (topic == null || topic.isEmpty()) {
            return "Invalid topic name: must not be empty";
        }
        if (topic.length() > MAX_TOPIC_NAME_LENGTH) {
            return "Invalid topic name: longer than " + MAX_TOPIC_NAME_LENGTH + " characters";
        }
        if (!TOPIC_NAME_PATTERN.matcher(topic).matches()) {
            return "Invalid topic name: '" + topic + "'. Topic names must match pattern: [A-Za-z0-9._-]+";
        }
        if (topic.equals(".") || topic.equals("..")) {
            return "Invalid topic name: '" + topic + "'. Topic names cannot be '.' or '..'";
        }
        if (isReservedDirectoryName(topic)) {
            return "Invalid topic name: '" + topic + "'. Reserved system directory name.";
        }
        return null;
    }

    public static boolean isValidTopicName(String topic) {
        return topicNameError(topic) == null;
    }

    /** Directory names under the data dir that are not topics (and are skipped by segment discovery). */
    private static boolean isReservedDirectoryName(String name) {
        return name.equals("raft") || name.equals("__consumer_offsets")
                || name.endsWith(".old") || name.equals(".snapshot-tmp") || name.equals(".snapshot-activate");
    }

    /** @throws IllegalArgumentException if the name is not a valid topic name. */
    public static void validateTopicName(String topic) {
        String error = topicNameError(topic);
        if (error != null) {
            throw new IllegalArgumentException(error);
        }
    }

    private void validateTopic(String topic) {
        validateTopicName(topic);
    }


    public Map<String, List<Path>> discoverSegments() throws IOException {
        Map<String, List<Path>> discovered = new ConcurrentHashMap<>();
        if (!Files.exists(dataDir)) return discovered;

        try (Stream<Path> topicDirs = Files.list(dataDir)) {
            topicDirs.filter(Files::isDirectory).forEach(topicDir -> {
                String topic = topicDir.getFileName().toString();
                if (isReservedDirectoryName(topic)) {
                    return;
                }
                List<Path> segmentPaths = new ArrayList<>();
                try (Stream<Path> files = Files.list(topicDir)) {
                    files.filter(p -> p.toString().endsWith(LOG_FILE_SUFFIX))
                         .forEach(segmentPaths::add);
                } catch (IOException e) {
                    logger.error("Error listing segments for topic {}", topic, e);
                }
                
                if (!segmentPaths.isEmpty()) {
                    segmentPaths.sort((p1, p2) -> p1.getFileName().compareTo(p2.getFileName()));
                    discovered.put(topic, segmentPaths);
                    
                    ConcurrentSkipListMap<Long, LogSegment> segments = topicSegments.computeIfAbsent(topic, k -> new ConcurrentSkipListMap<>());
                    for (Path logPath : segmentPaths) {
                        try {
                            LogSegment segment = new LogSegment(logPath, config.isLogSegmentFsync());
                            segments.put(segment.getBaseOffset(), segment);
                        } catch (IOException e) {
                            logger.error("Failed to load segment: {}", logPath, e);
                        }
                    }
                }
            });
        }
        return discovered;
    }

    public int getOpenSegmentCount() {
        return topicSegments.values().stream().mapToInt(ConcurrentSkipListMap::size).sum();
    }

    public void forceFlush() throws IOException {
        for (ConcurrentSkipListMap<Long, LogSegment> segments : topicSegments.values()) {
            for (LogSegment segment : segments.values()) {
                segment.forceFlush();
            }
        }
    }

    public void reconcileWithManifest(Map<String, Long> fileManifest) throws IOException {
        if (!Files.exists(dataDir)) return;
        try (Stream<Path> topicDirs = Files.list(dataDir)) {
            topicDirs.filter(Files::isDirectory).forEach(topicDir -> {
                String topic = topicDir.getFileName().toString();
                if (topic.equals("raft") || topic.equals("__consumer_offsets") || topic.endsWith(".old") || topic.equals(".snapshot-tmp") || topic.equals(".snapshot-activate")) return;
                long minManifestOffset = Long.MAX_VALUE;
                for (String manifestKey : fileManifest.keySet()) {
                    if (manifestKey.startsWith(topic + "/")) {
                        String filename = manifestKey.substring(topic.length() + 1);
                        if (filename.endsWith(LOG_FILE_SUFFIX)) {
                            try {
                                long baseOffset = Long.parseLong(filename.substring(0, filename.length() - LOG_FILE_SUFFIX.length()));
                                minManifestOffset = Math.min(minManifestOffset, baseOffset);
                            } catch (NumberFormatException ignored) {}
                        }
                    }
                }
                
                final long finalMinManifestOffset = minManifestOffset;
                
                try (Stream<Path> files = Files.list(topicDir)) {
                    files.filter(p -> p.toString().endsWith(LOG_FILE_SUFFIX)).forEach(logPath -> {
                        String filename = logPath.getFileName().toString();
                        long localBaseOffset = -1;
                        try {
                            localBaseOffset = Long.parseLong(filename.substring(0, filename.length() - LOG_FILE_SUFFIX.length()));
                        } catch (NumberFormatException ignored) {
                            return;
                        }
                        
                        String manifestKey = topic + "/" + filename;
                        Long expectedSize = fileManifest.get(manifestKey);
                        if (expectedSize == null) {
                            if (localBaseOffset >= finalMinManifestOffset) {
                                try {
                                    Files.delete(logPath);
                                    logger.info("Deleted stale segment during snapshot reconciliation: {}", logPath);
                                } catch (IOException e) {
                                    logger.error("Failed to delete stale segment {}", logPath, e);
                                }
                            }
                        } else {
                            try {
                                long currentSize = Files.size(logPath);
                                if (currentSize > expectedSize) {
                                    try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(logPath, java.nio.file.StandardOpenOption.WRITE)) {
                                        channel.truncate(expectedSize);
                                        logger.info("Truncated segment {} from {} to {} during snapshot reconciliation", logPath, currentSize, expectedSize);
                                    }
                                }
                            } catch (IOException e) {
                                logger.error("Failed to truncate segment {}", logPath, e);
                            }
                        }
                    });
                } catch (IOException e) {
                    logger.error("Error reconciling segments for topic {}", topic, e);
                }
            });
        }
    }

    public void close() throws IOException {
        IOException primaryException = null;
        for (ConcurrentSkipListMap<Long, LogSegment> segments : topicSegments.values()) {
            for (LogSegment segment : segments.values()) {
                try {
                    segment.close();
                } catch (IOException e) {
                    logger.error("Error closing segment for topic: {}", e.getMessage(), e);
                    if (primaryException == null) {
                        primaryException = e;
                    } else {
                        primaryException.addSuppressed(e);
                    }
                }
            }
        }
        
        topicSegments.clear();
        if (primaryException != null) {
            throw primaryException;
        }
    }
}
