package com.drmq.broker.raft;

import com.drmq.broker.MessageStore;
import com.drmq.broker.OffsetManager;
import com.drmq.broker.ClusterEventBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.drmq.protocol.*;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;


/**
 * Handles zipping up the broker's data directory (MessageStore and OffsetManager state)
 * into a single archive for transmission to lagging Raft followers.
 */
public class SnapshotManager {
    private static final Logger logger = LoggerFactory.getLogger(SnapshotManager.class);

    private final Path dataDir;
    private final MessageStore messageStore;
    private final OffsetManager offsetManager;

    public SnapshotManager(Path dataDir, MessageStore messageStore, OffsetManager offsetManager) {
        this.dataDir = dataDir;
        this.messageStore = messageStore;
        this.offsetManager = offsetManager;
    }

    /** Raised when staged snapshot files do not match what the leader said it sent. */
    public static class SnapshotIncompleteException extends RuntimeException {
        public SnapshotIncompleteException(String message) {
            super(message);
        }
    }

    private static final String STAGING_DIR = ".snapshot-tmp";
    private static final String ACTIVATE_MARKER = ".snapshot-activate";

    /**
     * Confirms that what was staged is the complete snapshot the leader described, and only then records that it
     * may be activated. Staged files are never activated without this: a transfer cut short by a crash, a leader
     * change or a network error leaves partial files behind, and moving those over live segments loses data.
     *
     * <p>Every staged file must be exactly the size in the manifest. Staged files the manifest does not mention are
     * leftovers of an earlier attempt and are removed. On a mismatch the staging area is discarded and
     * {@link SnapshotIncompleteException} is thrown, so the leader can send the snapshot again.
     */
    public static void prepareActivation(Path dataDir, Map<String, Long> fileManifest) throws IOException {
        Path staging = dataDir.resolve(STAGING_DIR);
        if (!Files.exists(staging)) {
            return;
        }
        if (!fileManifest.isEmpty()) {
            List<Path> stagedFiles = new ArrayList<>();
            try (Stream<Path> topicDirs = Files.list(staging)) {
                for (Path topicDir : (Iterable<Path>) topicDirs::iterator) {
                    if (!Files.isDirectory(topicDir)) continue;
                    try (Stream<Path> files = Files.list(topicDir)) {
                        files.forEach(stagedFiles::add);
                    }
                }
            }
            for (Path staged : stagedFiles) {
                String key = staged.getParent().getFileName() + "/" + staged.getFileName();
                Long expected = fileManifest.get(key);
                if (expected == null) {
                    logger.warn("Removing staged snapshot file {} that is not part of this snapshot", key);
                    Files.delete(staged);
                } else if (Files.size(staged) != expected) {
                    long actual = Files.size(staged);
                    discardStaged(dataDir);
                    throw new SnapshotIncompleteException("Staged snapshot file " + key + " has " + actual
                            + " bytes but the leader sent " + expected);
                }
            }
        }
        Path marker = dataDir.resolve(ACTIVATE_MARKER);
        try (java.nio.channels.FileChannel ch = java.nio.channels.FileChannel.open(marker,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ch.write(java.nio.ByteBuffer.wrap("active".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            ch.force(true);
        }
    }

    /** Deletes everything staged for a snapshot that was not (or will not be) installed. */
    public static void discardStaged(Path dataDir) throws IOException {
        Path staging = dataDir.resolve(STAGING_DIR);
        if (!Files.exists(staging)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(staging)) {
            for (Path path : (Iterable<Path>) paths.sorted(java.util.Comparator.reverseOrder())::iterator) {
                Files.deleteIfExists(path);
            }
        }
    }

    /**
     * Completes the activation of a snapshot that {@link #prepareActivation} approved. Safe to run again after a
     * crash part-way through (it is called at startup). Staged files that were never approved are an incomplete
     * download and are discarded instead.
     */
    public static void activateSnapshot(Path dataDir) throws IOException {
        Path tempSnapshotDir = dataDir.resolve(STAGING_DIR);
        Path markerFile = dataDir.resolve(ACTIVATE_MARKER);
        if (!Files.exists(markerFile)) {
            if (Files.exists(tempSnapshotDir)) {
                logger.warn("Discarding an incomplete snapshot download left in {}", tempSnapshotDir);
                discardStaged(dataDir);
            }
            return;
        }

        if (Files.exists(tempSnapshotDir)) {
            try (Stream<Path> tempDirs = Files.list(tempSnapshotDir)) {
                tempDirs.forEach(topicDir -> {
                    try {
                        String topicName = topicDir.getFileName().toString();
                        Path targetTopicDir = dataDir.resolve(topicName);
                        if (!Files.exists(targetTopicDir)) {
                            Files.createDirectories(targetTopicDir);
                        }

                        try (Stream<Path> chunkFiles = Files.list(topicDir)) {
                            chunkFiles.forEach(chunkFile -> {
                                try {
                                    Path targetFile = targetTopicDir.resolve(chunkFile.getFileName().toString());
                                    Files.move(chunkFile, targetFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                                } catch (IOException e) {
                                    throw new UncheckedIOException(e);
                                }
                            });
                        }
                    } catch (IOException e) {
                        logger.error("Error activating snapshot for topic {}", topicDir, e);
                        throw new UncheckedIOException(e);
                    }
                });
            }
        }

        if (Files.exists(tempSnapshotDir)) {
            try (java.util.stream.Stream<Path> tempDirs = Files.list(tempSnapshotDir)) {
                tempDirs.forEach(d -> {
                    try { Files.delete(d); } catch (Exception ignored) {}
                });
            }
            Files.delete(tempSnapshotDir);
        }
        Files.deleteIfExists(markerFile);
    }

    /**
     * Streams the incremental segments directly to the follower instead of zipping the entire MessageStore.
     */
    public static class SnapshotManifest {
        public final long snapshotIndex;
        public final long snapshotTerm;
        public final Map<String, Long> offsetState;
        public final Map<String, Long> fileManifest;
        public final List<Path> allSegmentsToStream;
        public final Map<Path, String> pathToTopic;
        public final com.google.protobuf.ByteString producerSequences;
        public final List<com.drmq.protocol.DeliveryCountRecord> deliveryCounts;

        public SnapshotManifest(long snapshotIndex, long snapshotTerm, Map<String, Long> offsetState,
                                Map<String, Long> fileManifest, List<Path> allSegmentsToStream,
                                Map<Path, String> pathToTopic, com.google.protobuf.ByteString producerSequences,
                                List<com.drmq.protocol.DeliveryCountRecord> deliveryCounts) {
            this.producerSequences = producerSequences;
            this.deliveryCounts = deliveryCounts;
            this.snapshotIndex = snapshotIndex;
            this.snapshotTerm = snapshotTerm;
            this.offsetState = offsetState;
            this.fileManifest = fileManifest;
            this.allSegmentsToStream = allSegmentsToStream;
            this.pathToTopic = pathToTopic;
        }
    }

    public SnapshotManifest freezeSnapshot(long snapshotIndex, long snapshotTerm, Map<String, Long> followerOffsets,
                                           com.google.protobuf.ByteString producerSequences,
                                           List<com.drmq.protocol.DeliveryCountRecord> deliveryCounts) {
        Map<String, Long> offsetState = offsetManager != null ? offsetManager.getAllOffsets() : Collections.emptyMap();
        Map<String, Long> fileManifest = new HashMap<>();
        List<Path> allSegmentsToStream = new ArrayList<>();
        Map<Path, String> pathToTopic = new HashMap<>();

        messageStore.lockForSnapshot(() -> {
            try {
                for (String topic : messageStore.getTopics()) {
                    long followerOffset = followerOffsets.getOrDefault(topic, -1L);
                    List<Path> segments = messageStore.getSegmentsForSync(topic, followerOffset);
                    for (Path segmentPath : segments) {
                        allSegmentsToStream.add(segmentPath);
                        pathToTopic.put(segmentPath, topic);
                        fileManifest.put(topic + "/" + segmentPath.getFileName().toString(), Files.size(segmentPath));
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });

        return new SnapshotManifest(snapshotIndex, snapshotTerm, offsetState, fileManifest, allSegmentsToStream, pathToTopic,
                producerSequences, deliveryCounts);
    }

    /**
     * Streams the frozen snapshot segments directly to the follower.
     */
    /**
     * @param leaderTerm the leader's CURRENT term. The chunk and done messages carry it so the follower accepts
     *                   them; the manifest's term is the term of the last applied entry, which can be older (right
     *                   after an election) and would be rejected by a follower that already knows the new term.
     */
    public void streamIncrementalSegments(
            SnapshotManifest manifest,
            long leaderTerm,
            String nodeId,
            com.drmq.broker.BrokerConfig.PeerAddress peer,
            java.util.function.Function<IncrementalSnapshotChunk,IncrementalSnapshotChunkResponse> chunkHandler,
            java.util.function.Function<IncrementalSnapshotDoneRequest, IncrementalSnapshotDoneResponse> doneHandler) {

        logger.info("[{}] Starting Incremental State Sync for peer {} at Raft index {}", nodeId, peer.id(), manifest.snapshotIndex);

        try {

            for (Path segmentPath : manifest.allSegmentsToStream) {
                String topic = manifest.pathToTopic.get(segmentPath);
                long exactLength = manifest.fileManifest.get(topic + "/" + segmentPath.getFileName().toString());
                streamFile(segmentPath, topic, leaderTerm, nodeId, exactLength, chunkHandler);
            }

            com.drmq.protocol.IncrementalSnapshotDoneRequest doneReq = com.drmq.protocol.IncrementalSnapshotDoneRequest.newBuilder()
                    .setTerm(leaderTerm)
                    .setLeaderId(nodeId)
                    .setLastIncludedIndex(manifest.snapshotIndex)
                    .setLastIncludedTerm(manifest.snapshotTerm)
                    .putAllOffsetManagerState(manifest.offsetState)
                    .putAllFileManifest(manifest.fileManifest)
                    .setProducerSequences(manifest.producerSequences)
                    .addAllDeliveryCounts(manifest.deliveryCounts)
                    .build();

            com.drmq.protocol.IncrementalSnapshotDoneResponse doneResp = doneHandler.apply(doneReq);
            if (doneResp == null || !doneResp.getSuccess()) {
                throw new IOException("Follower " + peer.id() + " rejected IncrementalSnapshotDoneRequest");
            }
            logger.info("[{}] Incremental State Sync completed successfully for peer {}", nodeId, peer.id());

        } catch (Exception e) {
            logger.error("[{}] Incremental State Sync failed for peer {}", nodeId, peer.id(), e);
            throw new RuntimeException(e);
        }
    }

    private void streamFile(Path filePath, String topic, long term, String leaderId, long exactLength,
                            Function<com.drmq.protocol.IncrementalSnapshotChunk, com.drmq.protocol.IncrementalSnapshotChunkResponse> chunkHandler) throws IOException {
        
        if (!Files.exists(filePath) || exactLength <= 0) return;
        
        String fileName = filePath.getFileName().toString();
        try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(filePath, StandardOpenOption.READ)) {
            long totalBytes = exactLength; 
            long offset = 0;
            long chunkSize = 2 * 1024 * 1024; 

            while (offset < totalBytes || totalBytes == 0) {
                long remaining = totalBytes - offset;
                long payloadSize = Math.min(chunkSize, remaining);
                boolean isDone = (offset + payloadSize >= totalBytes);

                com.google.protobuf.ByteString data;
                if (payloadSize > 0) {
                    java.nio.MappedByteBuffer mappedBuffer = channel.map(java.nio.channels.FileChannel.MapMode.READ_ONLY, offset, payloadSize);
                    data = com.google.protobuf.ByteString.copyFrom(mappedBuffer);
                } else {
                    data = com.google.protobuf.ByteString.EMPTY;
                }

                com.drmq.protocol.IncrementalSnapshotChunk chunkReq = com.drmq.protocol.IncrementalSnapshotChunk.newBuilder()
                        .setTerm(term)
                        .setLeaderId(leaderId)
                        .setTopic(topic)
                        .setFileName(fileName)
                        .setFileOffset(offset)
                        .setData(data)
                        .setIsLastChunkForFile(isDone)
                        .build();

                com.drmq.protocol.IncrementalSnapshotChunkResponse chunkResp = chunkHandler.apply(chunkReq);
                if (chunkResp == null || !chunkResp.getSuccess()) {
                    throw new IOException("Follower rejected file chunk for " + fileName);
                }

                if (isDone) break;
                offset += payloadSize;
            }
        }
    }
}
