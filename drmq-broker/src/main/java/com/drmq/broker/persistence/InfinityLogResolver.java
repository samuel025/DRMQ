package com.drmq.broker.persistence;

import com.drmq.broker.BrokerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayDeque;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ConcurrentSkipListSet;

/**
 * InfinityLogResolver enables transparent tiered storage for DRMQ.
 * It fetches archived log segments from S3/cloud storage back to the local disk when a consumer requests a
 * historical offset whose segment has been deleted locally.
 *
 * <p>The archive listing for a topic is read once and then kept up to date by {@link #noteArchived}: a segment is
 * only ever missing locally because this node archived it, so there is nothing else to discover. Segments that are
 * fetched back are capped at {@code s3MaxRestoredSegments}; the oldest are dropped from local disk again (they are
 * still in the archive).
 */
public class InfinityLogResolver {
    private static final Logger logger = LoggerFactory.getLogger(InfinityLogResolver.class);

    private final S3Client s3Client;
    private final BrokerConfig config;
    private final LogManager logManager;

    /** Base offsets of the archived segments of each topic, loaded lazily on first use. */
    private final ConcurrentHashMap<String, ConcurrentSkipListSet<Long>> archivedBases = new ConcurrentHashMap<>();

    private record Restored(String topic, long baseOffset, LogSegment segment) { }

    private final ArrayDeque<Restored> restored = new ArrayDeque<>();

    public InfinityLogResolver(S3Client s3Client, BrokerConfig config, LogManager logManager) {
        this.s3Client = s3Client;
        this.config = config;
        this.logManager = logManager;
    }

    /** Records that a segment was uploaded, so later lookups find it without listing the bucket again. */
    public void noteArchived(String topic, long baseOffset) {
        archivedBases.computeIfPresent(topic, (t, bases) -> {
            bases.add(baseOffset);
            return bases;
        });
    }

    private ConcurrentSkipListSet<Long> archivedBases(String topic) {
        return archivedBases.computeIfAbsent(topic, t -> {
            ConcurrentSkipListSet<Long> bases = new ConcurrentSkipListSet<>();
            ListObjectsV2Request listReq = ListObjectsV2Request.builder()
                    .bucket(config.getS3ArchiveBucket())
                    .prefix(prefix(t))
                    .build();
            try {
                while (true) {
                    ListObjectsV2Response resp = s3Client.listObjectsV2(listReq);
                    for (S3Object obj : resp.contents()) {
                        String filename = obj.key().substring(obj.key().lastIndexOf('/') + 1);
                        if (filename.endsWith(".log")) {
                            try {
                                bases.add(Long.parseLong(filename.substring(0, filename.length() - ".log".length())));
                            } catch (NumberFormatException ignored) {
                                // not one of ours
                            }
                        }
                    }
                    if (!Boolean.TRUE.equals(resp.isTruncated())) {
                        break;
                    }
                    listReq = listReq.toBuilder().continuationToken(resp.nextContinuationToken()).build();
                }
            } catch (RuntimeException e) {
                throw new ArchiveUnavailableException("Could not list the archive for topic " + t, e);
            }
            return bases;
        });
    }

    private static String prefix(String topic) {
        return "archive/shared/" + topic + "/";
    }

    /**
     * Attempts to resolve a missing offset by fetching the appropriate segment from cloud storage.
     *
     * @return the segment now available locally, or null if the archive holds no segment for that offset
     * @throws ArchiveUnavailableException if the archive could not be read, so the caller must not assume the
     *         data does not exist
     */
    public LogSegment resolveMissingSegment(String topic, long targetOffset) {
        if (s3Client == null || config.getS3ArchiveBucket() == null) {
            return null; // InfinityLog not configured
        }

        Long bestBaseOffset = archivedBases(topic).floor(targetOffset);
        if (bestBaseOffset == null) {
            logger.debug("[InfinityLog] Offset {} not found in any archived segment for topic {}", targetOffset, topic);
            return null;
        }
        String fileName = String.format("%020d.log", bestBaseOffset);
        String key = prefix(topic) + fileName;

        synchronized ((topic + "-" + bestBaseOffset).intern()) {
            ConcurrentSkipListMap<Long, LogSegment> topicMap = logManager.getAllSegments()
                    .computeIfAbsent(topic, k -> new ConcurrentSkipListMap<>());
            LogSegment existing = topicMap.get(bestBaseOffset);
            if (existing != null) {
                return existing;
            }

            Path topicDir = Paths.get(config.getDataDir()).resolve(topic);
            Path localPath = topicDir.resolve(fileName);
            Path tmpPath = topicDir.resolve(fileName + ".tmp");
            try {
                if (!Files.exists(localPath)) {
                    Files.createDirectories(topicDir);
                    logger.info("[InfinityLog] Downloading segment {} to {}", key, tmpPath);
                    Files.deleteIfExists(tmpPath);
                    s3Client.getObject(GetObjectRequest.builder()
                            .bucket(config.getS3ArchiveBucket())
                            .key(key)
                            .build(), tmpPath);
                    Files.move(tmpPath, localPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                    logger.info("[InfinityLog] Recovered segment to {}", localPath);
                }
                LogSegment segment = new LogSegment(localPath, config.isLogSegmentFsync());
                topicMap.put(bestBaseOffset, segment);
                trackRestored(topic, bestBaseOffset, segment);
                return segment;
            } catch (IOException | RuntimeException e) {
                try {
                    Files.deleteIfExists(tmpPath);
                } catch (IOException ignored) {
                    // best effort
                }
                throw new ArchiveUnavailableException("Could not fetch " + key + " from the archive", e);
            }
        }
    }

    /** Keeps the number of segments fetched back from the archive bounded. */
    private void trackRestored(String topic, long baseOffset, LogSegment segment) {
        synchronized (restored) {
            restored.addLast(new Restored(topic, baseOffset, segment));
            while (restored.size() > config.getS3MaxRestoredSegments()) {
                Restored oldest = restored.pollFirst();
                ConcurrentSkipListMap<Long, LogSegment> map = logManager.getAllSegments().get(oldest.topic());
                // Only drop it if it is still the segment in the map: retention may already have archived and
                // removed it. It came from the archive, so nothing is lost.
                if (map != null && map.remove(oldest.baseOffset(), oldest.segment())) {
                    try {
                        oldest.segment().delete();
                        logger.info("[InfinityLog] Dropped restored segment {} of {} from local disk",
                                oldest.baseOffset(), oldest.topic());
                    } catch (IOException e) {
                        logger.warn("[InfinityLog] Could not delete restored segment {}", oldest.segment().getFilePath(), e);
                        map.put(oldest.baseOffset(), oldest.segment());
                    }
                }
            }
        }
    }
}
