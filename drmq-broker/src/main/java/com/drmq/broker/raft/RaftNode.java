package com.drmq.broker.raft;

import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.BrokerMetrics;
import com.drmq.broker.MessageStore;
import com.drmq.broker.OffsetManager;
import com.drmq.broker.ClusterEventBuffer;
import com.drmq.protocol.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.file.StandardCopyOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

/**
 * Core Raft consensus state machine.
 *
 * Implements leader election, log replication, and commitment as described in
 * "In Search of an Understandable Consensus Algorithm" (Ongaro et al., 2014).
 */
public class RaftNode {
    private static final Logger logger = LoggerFactory.getLogger(RaftNode.class);

    // Raft timing constants — randomized election timeout prevents split votes
    private static final long ELECTION_TIMEOUT_MIN_MS = 1000;
    private static final long ELECTION_TIMEOUT_MAX_MS = 2000;
    private static final long HEARTBEAT_INTERVAL_MS = 300;

    // Proposal timeout — how long a client blocks waiting for Raft commitment
    private static final long PROPOSAL_TIMEOUT_SECONDS = 60;
    

    private static final long STALE_PROPOSAL_THRESHOLD_MS = 65000;  
    private static final long PROPOSAL_CLEANUP_INTERVAL_MS = 5000;  
    private static final int MAX_PENDING_PROPOSALS = 10000;  


    private static final int MAX_AGGREGATION_DRAIN = 512;
    private static final long AGGREGATOR_LINGER_MS = 2;   
    private static final int MAX_INFLIGHT_RPCS = 4;

    private volatile long currentTerm;
    private volatile String votedFor;    
    private final RaftLog raftLog;

    private volatile RaftState state;
    private volatile long commitIndex; 
    private volatile long lastApplied;   
    private volatile long lastAppliedTerm;
    private volatile String leaderId;  

    private final Map<String, Long> nextIndex;   
    private final Map<String, Long> matchIndex; 
    private final Map<String, Boolean> snapshotInProgress = new ConcurrentHashMap<>();
    /**
     * Raft index of each in-flight snapshot, by peer. The log must keep everything after it: once the snapshot is
     * installed the follower continues from that index, and if the leader trimmed past it during a long transfer
     * the follower would need yet another snapshot, indefinitely under steady writes.
     */
    private final Map<String, Long> snapshotPinIndex = new ConcurrentHashMap<>();

    private final String nodeId;
    private final String host;
    private final int port;
    private final List<PeerAddress> peers;
    private final MessageStore messageStore;
    private final OffsetManager offsetManager;  
    private final SnapshotManager snapshotManager;
    private final Path dataDir;
    private final Path stateFilePath;
    private final long raftCompactThreshold;
    private final boolean raftFsyncEnabled;

    private final AtomicBoolean isCompacting = new AtomicBoolean(false);

    private final Map<String, Function<RequestVoteRequest, RequestVoteResponse>> voteRpcHandlers = new ConcurrentHashMap<>();
    private final Map<String, List<Function<AppendEntriesRequest, AppendEntriesResponse>>> appendRpcHandlerPools = new ConcurrentHashMap<>();
    private final Map<String, Function<PreVoteRequest, PreVoteResponse>> preVoteRpcHandlers = new ConcurrentHashMap<>();
    private final Map<String, Function<RequestTopicOffsetsRequest, RequestTopicOffsetsResponse>> requestTopicOffsetsRpcHandlers = new ConcurrentHashMap<>();
    private final Map<String, Function<IncrementalSnapshotChunk, IncrementalSnapshotChunkResponse>> incrementalSnapshotChunkRpcHandlers = new ConcurrentHashMap<>();
    private final Map<String, Function<IncrementalSnapshotDoneRequest, IncrementalSnapshotDoneResponse>> incrementalSnapshotDoneRpcHandlers = new ConcurrentHashMap<>();
    private final Map<String, Function<AppendEntriesRequest, AppendEntriesResponse>> heartbeatRpcHandlers = new ConcurrentHashMap<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);
    private final ExecutorService raftExecutor;
    private final ExecutorService snapshotExecutor;

    /** Highest index whose entry has been completely applied (lastApplied is advanced just before applying). */
    private volatile long appliedThrough;
    private volatile long checkpointedIndex;
    private volatile long lastCheckpointMs;
    private final AtomicBoolean checkpointInProgress = new AtomicBoolean(false);
    private static final long CHECKPOINT_INTERVAL_MS = 1000;
    private final ExecutorService applyExecutor;
    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;    
    private ScheduledFuture<?> proposalCleanupTimer;
    private ScheduledFuture<?> stateSaveTimer;
    private ScheduledFuture<?> quorumCheckTimer;
    private volatile boolean running = false;
    private volatile boolean stateSaveNeeded = false;
    private final Object stateFileLock = new Object();
    private long stateSaveSeq = 0;        // guarded by lock
    private long lastPersistedSeq = 0;    // guarded by stateFileLock
    private volatile long electionStartNanos;
    private volatile long lastHeartbeatReceivedMs;
    private volatile boolean startupGrace = true;
    /** True while a Tier-2 snapshot is being installed; AppendEntries is rejected meanwhile. */
    private volatile boolean snapshotInstalling = false;

    private static class ProposalState {
        final long term;
        final CompletableFuture<Long> future;
        final long createdAtNanos;
        volatile boolean timedOut = false;

        ProposalState(long term, CompletableFuture<Long> future) {
            this.term = term;
            this.future = future;
            this.createdAtNanos = System.nanoTime();
        }
    }

    /**
     * Holds multiple client futures that were coalesced into a single RaftEntry.
     * When the entry is applied, offsets are distributed sequentially to each constituent.
     */
    private static class AggregatedProposalState extends ProposalState {
        final List<ProposalRequest> constituents;
        final ProduceBatchRequest batchRequest;

        AggregatedProposalState(long term, List<ProposalRequest> constituents, ProduceBatchRequest batchRequest) {
            super(term, new CompletableFuture<>());
            this.constituents = constituents;
            this.batchRequest = batchRequest;
        }
    }

    /**
     * Represents a single client proposal waiting in the aggregation queue.
     */
    private static class ProposalRequest {
        final String topic;
        final List<ProduceBatchRequest.BatchEntry> entries;
        final CompletableFuture<Long> future;
        final long createdAtNanos;
        final long producerId;
        final long firstSequence;
        final boolean entryStamped;
        List<InFlight> entryRefs;

        ProposalRequest(String topic, List<ProduceBatchRequest.BatchEntry> entries,
                        CompletableFuture<Long> future) {
            this(topic, entries, future, 0, 0);
        }

        ProposalRequest(String topic, List<ProduceBatchRequest.BatchEntry> entries,
                        CompletableFuture<Long> future, long producerId, long firstSequence) {
            this.topic = topic;
            this.entries = entries;
            this.future = future;
            this.createdAtNanos = System.nanoTime();
            this.producerId = producerId;
            this.firstSequence = firstSequence;
            boolean stamped = false;
            if (producerId == 0) {
                for (var e : entries) if (e.getProducerId() != 0) { stamped = true; break; }
            }
            this.entryStamped = stamped;
        }

        long lastSequence() { return firstSequence + entries.size() - 1; }
    }

    private static final class InFlight {
        final long firstSequence, lastSequence, epoch;
        final CompletableFuture<?> future;
        long index = -1, term = -1;
        long delta = 0;
        InFlight(long firstSequence, long lastSequence, long epoch, CompletableFuture<?> future) {
            this.firstSequence = firstSequence; this.lastSequence = lastSequence; this.epoch = epoch; this.future = future;
        }
        void bind(long index, long term) { this.index = index; this.term = term; }
        CompletableFuture<?> future() { return future; }
    }

    private static final int MAX_TRACKED_PRODUCERS = 100_000;
    private final ProducerSequenceTable producerSequences = new ProducerSequenceTable(MAX_TRACKED_PRODUCERS);
    private static final int MAX_TRACKED_DELIVERY_COUNTS = 10_000;
    private final Map<String, java.util.concurrent.ConcurrentSkipListMap<Long, Integer>> deliveryCounts = new ConcurrentHashMap<>();

    private static String deliveryCountKey(String group, String topic) {
        return group + '\u0000' + topic;
    }

    private void recordDeliveryCount(String group, String topic, long offset, int count) {
        var perOffset = deliveryCounts.computeIfAbsent(deliveryCountKey(group, topic), k -> new java.util.concurrent.ConcurrentSkipListMap<>());
        perOffset.put(offset, count);
        while (perOffset.size() > MAX_TRACKED_DELIVERY_COUNTS) perOffset.pollFirstEntry();
    }

    private void pruneDeliveryCounts(String group, String topic, long committedOffset) {
        var perOffset = deliveryCounts.get(deliveryCountKey(group, topic));
        if (perOffset != null) perOffset.headMap(committedOffset).clear();
    }

    public Map<Long, Integer> getDeliveryCounts(String group, String topic) {
        var perOffset = deliveryCounts.get(deliveryCountKey(group, topic));
        return perOffset == null ? Map.of() : new java.util.HashMap<>(perOffset);
    }

    private List<DeliveryCountRecord> exportDeliveryCounts() {
        List<DeliveryCountRecord> records = new ArrayList<>();
        for (var e : deliveryCounts.entrySet()) {
            int split = e.getKey().indexOf('\u0000');
            String group = e.getKey().substring(0, split);
            String topic = e.getKey().substring(split + 1);
            for (var c : e.getValue().entrySet()) {
                records.add(DeliveryCountRecord.newBuilder().setConsumerGroup(group).setTopic(topic)
                        .setOffset(c.getKey()).setCount(c.getValue()).build());
            }
        }
        return records;
    }

    private void replaceDeliveryCounts(List<DeliveryCountRecord> records) {
        deliveryCounts.clear();
        for (DeliveryCountRecord r : records) {
            recordDeliveryCount(r.getConsumerGroup(), r.getTopic(), r.getOffset(), (int) r.getCount());
        }
    }

    private com.google.protobuf.ByteString exportProducerSequences() throws IOException {
        var out = new java.io.ByteArrayOutputStream();
        producerSequences.writeTo(out);
        return com.google.protobuf.ByteString.copyFrom(out.toByteArray());
    }

    public boolean hasStoredSequence(long producerId, String topic, long sequence) {
        return producerSequences.offsetOf(producerId, topic, sequence) >= 0;
    }

    public boolean hasProducer(long producerId, String topic) {
        return producerSequences.contains(producerId, topic);
    }
    private final Map<ProducerSequenceTable.Key, java.util.ArrayDeque<InFlight>> inFlightSequenced = new HashMap<>();
    private long drainEpoch = 0;
    private final Map<ProducerSequenceTable.Key, HashMap<Long, InFlight>> inFlightEntries = new HashMap<>();
    private int inFlightEntryCount = 0;
    private volatile long leaderNoopIndex = Long.MAX_VALUE;

    private static class AtomicProposalRequest {
        final List<AtomicBatchTopicSlice> slices;
        final CompletableFuture<Map<String, Long>> future;
        final long createdAtNanos;
        final long producerId;
        final long sequence;

        AtomicProposalRequest(List<AtomicBatchTopicSlice> slices,
                              CompletableFuture<Map<String, Long>> future, long producerId, long sequence) {
            this.slices = slices;
            this.future = future;
            this.createdAtNanos = System.nanoTime();
            this.producerId = producerId;
            this.sequence = sequence;
        }
    }

    private static class AtomicAggregatedProposalState extends ProposalState {
        final List<AtomicProposalRequest> constituents;
        final List<Map<String, Integer>> constituentStartPositions;
        final com.drmq.protocol.AtomicBatchRequest atomicBatchRequest;

        AtomicAggregatedProposalState(long term, List<AtomicProposalRequest> constituents,
                                       List<Map<String, Integer>> constituentStartPositions,
                                       com.drmq.protocol.AtomicBatchRequest atomicBatchRequest) {
            super(term, new CompletableFuture<>());
            this.constituents = constituents;
            this.constituentStartPositions = constituentStartPositions;
            this.atomicBatchRequest = atomicBatchRequest;
        }
    }

    private final Map<Long, ProposalState> pendingProposals = new ConcurrentHashMap<>();
    private final Map<Long, Object> parsedPayloadCache = new ConcurrentHashMap<>();


    private final Map<String, Long> lastLogTime = new ConcurrentHashMap<>();
    private final Map<String, Long> lastContactTime = new ConcurrentHashMap<>();
    private static final long LOG_RATE_LIMIT_MS = 1000;  

    private long snapshotReceiveOffset = 0;
    private java.io.OutputStream snapshotReceiveStream = null;
    private Path snapshotTempFile = null;
    private long expectedSnapshotIndex = -1;

    private final Map<String, AtomicBoolean> isHeartbeatInFlight = new ConcurrentHashMap<>();
    private final Map<String, AtomicBoolean> isVoteInFlight = new ConcurrentHashMap<>();
    private final Map<String, AtomicBoolean> isPreVoteInFlight = new ConcurrentHashMap<>();

    /**
     * Per-peer pipeline state for pipelined AppendEntries replication.
     * Allows up to MAX_INFLIGHT_RPCS concurrent RPCs per peer.
     */
    private static class PeerReplicationState {
        final Semaphore pipelineSlots = new Semaphore(MAX_INFLIGHT_RPCS);
        final AtomicInteger connectionRoundRobin = new AtomicInteger(0);
        final AtomicBoolean pipelineFillScheduled = new AtomicBoolean(false);
    }
    private final Map<String, PeerReplicationState> peerPipelineState = new ConcurrentHashMap<>();

    private final LinkedBlockingQueue<Runnable> logAppenderQueue =
            new LinkedBlockingQueue<>(10000);
    private volatile Thread logAppenderThread;
    
    private long uncommittedNextIndex = 1;

    // Proposal aggregation queue — lock-free intake, drained by aggregator thread
    private final LinkedBlockingQueue<ProposalRequest> proposalQueue =
            new LinkedBlockingQueue<>(MAX_PENDING_PROPOSALS);
    private volatile Thread aggregatorThread;

    // Atomic proposal aggregation queue — same pattern, but for cross-topic atomic requests
    private final LinkedBlockingQueue<AtomicProposalRequest> atomicProposalQueue =
            new LinkedBlockingQueue<>(MAX_PENDING_PROPOSALS);
    private volatile Thread atomicAggregatorThread;

    public RaftNode(String nodeId, String host, int port, List<PeerAddress> peers,
                    MessageStore messageStore, OffsetManager offsetManager, Path dataDir,
                    long raftCompactThreshold, boolean raftFsyncEnabled) throws IOException {
        this.nodeId = nodeId;
        this.host = (host != null && !host.isBlank()) ? host.trim() : "localhost";
        this.port = port;
        this.peers = peers;
        this.messageStore = messageStore;
        this.offsetManager = offsetManager;
        this.dataDir = dataDir;
        this.snapshotManager = new SnapshotManager(dataDir, messageStore, offsetManager);
        this.raftCompactThreshold = raftCompactThreshold;
        this.raftFsyncEnabled = raftFsyncEnabled;
        this.raftLog = new RaftLog(dataDir, raftFsyncEnabled);
        this.state = RaftState.FOLLOWER;
        this.commitIndex = 0;
        this.lastApplied = 0;
        this.nextIndex = new ConcurrentHashMap<>();
        this.matchIndex = new ConcurrentHashMap<>();
        this.raftExecutor = Executors.newFixedThreadPool(
                Math.max(8, peers.size() * (MAX_INFLIGHT_RPCS + 1) + 4),
                r -> {
                    Thread t = new Thread(r, "raft-rpc-" + nodeId);
                    t.setDaemon(true);
                    return t;
                });
        this.snapshotExecutor = Executors.newCachedThreadPool(
                r -> {
                    Thread t = new Thread(r, "raft-snapshot-" + nodeId);
                    t.setDaemon(true);
                    return t;
                });
        this.applyExecutor = Executors.newSingleThreadExecutor(
                r -> {
                    Thread t = new Thread(r, "raft-apply-" + nodeId);
                    t.setDaemon(true);
                    return t;
                });

        Path raftDir = dataDir.resolve("raft");
        Files.createDirectories(raftDir);
        this.stateFilePath = raftDir.resolve("state.properties");
        loadPersistentState();
    }

    public RaftNode(String nodeId, int port, List<PeerAddress> peers,
                    MessageStore messageStore, OffsetManager offsetManager, Path dataDir,
                    long raftCompactThreshold, boolean raftFsyncEnabled) throws IOException {
        this(nodeId, "localhost", port, peers, messageStore, offsetManager, dataDir, raftCompactThreshold, raftFsyncEnabled);
    }

    public RaftNode(String nodeId, int port, List<PeerAddress> peers,
                    MessageStore messageStore, OffsetManager offsetManager, Path dataDir) throws IOException {
        this(nodeId, "localhost", port, peers, messageStore, offsetManager, dataDir, 1000L, true);
    }

  
    private boolean shouldLog(String key) {
        long now = System.currentTimeMillis();
        Long lastTime = lastLogTime.get(key);
        if (lastTime == null || (now - lastTime) >= LOG_RATE_LIMIT_MS) {
            lastLogTime.put(key, now);
            return true;
        }
        return false;
    }

   
    public void start() {
        running = true;
        startupGrace = true;
        resetElectionTimer();
        startProposalCleanupTask();
        
        aggregatorThread = new Thread(this::aggregatorLoop, "raft-aggregator-" + nodeId);
        aggregatorThread.setDaemon(true);
        aggregatorThread.start();

        atomicAggregatorThread = new Thread(this::atomicAggregatorLoop, "raft-atomic-aggregator-" + nodeId);
        atomicAggregatorThread.setDaemon(true);
        atomicAggregatorThread.start();

        logAppenderThread = new Thread(this::logAppenderLoop, "raft-log-appender-" + nodeId);
        logAppenderThread.setDaemon(true);
        logAppenderThread.start();

        stateSaveTimer = scheduler.scheduleAtFixedRate(() -> {
            if (stateSaveNeeded) {
                savePersistentState();
            }
        }, 1, 1, TimeUnit.SECONDS);

        logger.info("[{}] Raft node started (term={}, state=FOLLOWER, peers={})",
                nodeId, currentTerm, peers.size());
    }
    
    /**
     * Start a periodic task to clean up stale pending proposals.
     * Prevents unbounded growth of pendingProposals when replication fails.
     */
    private void startProposalCleanupTask() {
        proposalCleanupTimer = scheduler.scheduleAtFixedRate(
                this::cleanupStaleProposals,
                PROPOSAL_CLEANUP_INTERVAL_MS,
                PROPOSAL_CLEANUP_INTERVAL_MS,
                TimeUnit.MILLISECONDS);
    }
    
    /**
     * Remove proposals that have been pending for too long.
     * These are proposals that timed out but were never applied.
     */
    private void cleanupStaleProposals() {
        if (!running) return;
        
        long now = System.nanoTime();
        long staleThresholdNanos = TimeUnit.MILLISECONDS.toNanos(STALE_PROPOSAL_THRESHOLD_MS);
        int removed = 0;
        
        for (var iter = pendingProposals.entrySet().iterator(); iter.hasNext(); ) {
            var entry = iter.next();
            ProposalState ps = entry.getValue();
            long ageNanos = now - ps.createdAtNanos;
            
            if (ageNanos > staleThresholdNanos) {
                iter.remove();
                IOException err = new IOException("Proposal removed: stale after " + 
                        TimeUnit.NANOSECONDS.toMillis(ageNanos) + "ms");
                failProposalConstituents(ps, err);
                removed++;
            }
        }
        
        if (removed > 0) {
            logger.warn("[{}] Cleaned up {} stale proposals, {} remaining",
                    nodeId, removed, pendingProposals.size());
        }
    }

    /**
     * Fail a proposal and all its constituent futures (for aggregated and atomic-aggregated proposals).
     */
    private void failProposalConstituents(ProposalState ps, Exception cause) {
        if (ps instanceof AtomicAggregatedProposalState aaps) {
            for (AtomicProposalRequest req : aaps.constituents) {
                req.future.completeExceptionally(cause);
            }
        } else if (ps instanceof AggregatedProposalState aps) {
            for (ProposalRequest req : aps.constituents) {
                req.future.completeExceptionally(cause);
            }
        }
        ps.future.completeExceptionally(cause);
    }

    /**
     * Runs on the log appender thread: durably append entries proposed in {@code proposalTerm}.
     *
     * If leadership was lost (or the term changed) after the proposal was queued, the entries
     * are dropped instead of appended. Their indexes may already be reused by a newer leader's
     * entries (or by this node's next leadership), and the proposals were failed by stepDown().
     */
    private void appendLeaderEntries(long proposalTerm, List<RaftEntry> toAppend) {
        // Deliberately not under `lock`: the fsync would stall every RPC handler. A leadership
        // change racing this check is still safe, because RaftLog.append rejects non-contiguous
        // indexes and the failure is contained per task by logAppenderLoop.
        if (state != RaftState.LEADER || currentTerm != proposalTerm) {
            logger.debug("[{}] Dropping queued append of {} entries: no longer leader of term {}",
                    nodeId, toAppend.size(), proposalTerm);
            return;
        }
        try {
            raftLog.append(toAppend);
        } catch (IOException e) {
            logger.error("[{}] Failed to append {} entries to RaftLog; stepping down", nodeId, toAppend.size(), e);
            stepDownLocked(proposalTerm);
            return;
        }
        sendHeartbeats();
    }

    /**
     * Queue work for the log appender without ever blocking. Callers hold {@link #lock}; blocking
     * on a full queue (e.g. behind a slow fsync) would stall every vote/AppendEntries handler.
     * A full queue is reported as backpressure, and the caller rolls the proposal back.
     */
    private void enqueueAppend(Runnable task) throws IOException {
        if (!logAppenderQueue.offer(task)) {
            throw new IOException("Raft log appender queue full (" + logAppenderQueue.size()
                    + "). Apply backpressure.");
        }
    }

    private void logAppenderLoop() {
        logger.info("[{}] Log appender thread started", nodeId);
        List<Runnable> drained = new ArrayList<>(64);
        while (running) {
            try {
                drained.clear();
                Runnable first = logAppenderQueue.poll(100, TimeUnit.MILLISECONDS);
                if (first == null) continue;
                drained.add(first);
                logAppenderQueue.drainTo(drained, 63); 
                for (Runnable task : drained) {
                    // Isolate each task: one failure must not discard the rest of the drained
                    // batch, whose indexes were already handed out to proposals.
                    try {
                        task.run();
                    } catch (Exception e) {
                        logger.error("[{}] Log appender task failed", nodeId, e);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                logger.error("[{}] Log appender error", nodeId, e);
            }
        }
        logger.info("[{}] Log appender thread stopped", nodeId);
    }

    private boolean inFlightIsLive(InFlight f) {
        return inFlightIsLive(f, drainEpoch);
    }

    private boolean inFlightIsLive(InFlight f, long currentEpoch) {
        if (f.future.isCompletedExceptionally()) return false;
        if (f.future.isDone()) return true;
        if (f.index < 0) return f.epoch == currentEpoch;
        ProposalState ps = pendingProposals.get(f.index);
        return ps != null && ps.term == f.term;
    }

    private boolean awaitSequencingReady() {
        long deadline = System.nanoTime() + 2_000_000_000L;
        while (!sequencingReady() && state == RaftState.LEADER && System.nanoTime() < deadline) {
            try { Thread.sleep(5); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
        }
        return sequencingReady();
    }

    private final Map<ProducerSequenceTable.Key, java.util.ArrayDeque<InFlight>> inFlightAtomic = new HashMap<>();
    private long atomicDrainEpoch = 0;

    private List<AtomicProposalRequest> dropDuplicateAtomic(List<AtomicProposalRequest> drained) {
        boolean any = false;
        for (AtomicProposalRequest r : drained) if (r.producerId != 0) { any = true; break; }
        if (!any) return drained;

        atomicDrainEpoch++;
        boolean ready = awaitSequencingReady();
        List<AtomicProposalRequest> keep = new ArrayList<>(drained.size());
        for (AtomicProposalRequest req : drained) {
            if (req.producerId == 0) { keep.add(req); continue; }
            if (!ready) {
                req.future.completeExceptionally(new IOException("NOT_LEADER:" + (leaderId != null ? getLeaderAddress() : "UNKNOWN")));
                continue;
            }
            Map<String, Long> offsets = new LinkedHashMap<>();
            for (AtomicBatchTopicSlice slice : req.slices) {
                long off = producerSequences.offsetOf(req.producerId, slice.getTopic(), req.sequence);
                if (off < 0) { offsets = null; break; }
                offsets.put(slice.getTopic(), off);
            }
            if (offsets != null) { req.future.complete(offsets); continue; }

            var inflight = inFlightAtomic.computeIfAbsent(new ProducerSequenceTable.Key(req.producerId, ""), k -> new java.util.ArrayDeque<>());
            inflight.removeIf(f -> !inFlightIsLive(f, atomicDrainEpoch));
            InFlight same = null;
            for (InFlight f : inflight) if (f.firstSequence == req.sequence) { same = f; break; }
            if (same != null) {
                @SuppressWarnings("unchecked") CompletableFuture<Map<String, Long>> original = (CompletableFuture<Map<String, Long>>) same.future;
                original.whenComplete((m, ex) -> {
                    if (ex != null) req.future.completeExceptionally(ex);
                    else req.future.complete(m);
                });
                continue;
            }
            inflight.add(new InFlight(req.sequence, req.sequence, atomicDrainEpoch, req.future));
            while (inflight.size() > 256) inflight.pollFirst();
            keep.add(req);
        }
        return keep;
    }

    private void dropDuplicateEntries(ProposalRequest req, List<ProposalRequest> keep) {
        List<ProduceBatchRequest.BatchEntry> fresh = new ArrayList<>();
        List<CompletableFuture<Long>> waitFor = new ArrayList<>();
        long appliedFirst = -1;
        CompletableFuture<Long> tail = new CompletableFuture<>();
        List<InFlight> refs = new ArrayList<>();

        for (var e : req.entries) {
            long pid = e.getProducerId();
            if (pid == 0) { fresh.add(e); continue; }
            long seq = e.getSequence();
            long stored = producerSequences.offsetOf(pid, req.topic, seq);
            if (stored >= 0) { if (appliedFirst < 0) appliedFirst = stored; continue; }
            var key = new ProducerSequenceTable.Key(pid, req.topic);
            var perKey = inFlightEntries.computeIfAbsent(key, k -> new HashMap<>());
            InFlight f = perKey.get(seq);
            if (f != null && inFlightIsLive(f)) {
                @SuppressWarnings("unchecked") CompletableFuture<Long> original = (CompletableFuture<Long>) f.future;
                final long d = f.delta;
                waitFor.add(original.thenApply(base -> base + d));
                continue;
            }
            InFlight mine = new InFlight(seq, seq, drainEpoch, tail);
            mine.delta = fresh.size();
            perKey.put(seq, mine);
            inFlightEntryCount++;
            refs.add(mine);
            fresh.add(e);
        }
        if (inFlightEntryCount > 200_000) {
            inFlightEntries.values().removeIf(m -> { m.values().removeIf(f -> !inFlightIsLive(f)); return m.isEmpty(); });
            inFlightEntryCount = inFlightEntries.values().stream().mapToInt(Map::size).sum();
        }

        if (!fresh.isEmpty()) {
            ProposalRequest toSend = new ProposalRequest(req.topic, fresh, tail);
            toSend.entryRefs = refs;
            waitFor.add(0, tail);
            keep.add(toSend);
        } else if (waitFor.isEmpty()) {
            req.future.complete(Math.max(0, appliedFirst));
            return;
        }
        CompletableFuture<Long> first = waitFor.get(0);
        CompletableFuture.allOf(waitFor.toArray(new CompletableFuture[0])).whenComplete((v, ex) -> {
            if (ex != null) req.future.completeExceptionally(ex instanceof java.util.concurrent.CompletionException && ex.getCause() != null ? ex.getCause() : ex);
            else req.future.complete(first.join());
        });
    }

    private boolean sequencingReady() {
        return state == RaftState.LEADER && lastApplied >= leaderNoopIndex;
    }

    private List<ProposalRequest> dropDuplicateSequences(List<ProposalRequest> drained) {
        boolean any = false;
        for (ProposalRequest r : drained) if (r.producerId != 0 || r.entryStamped) { any = true; break; }
        if (!any) return drained;

        drainEpoch++;
        boolean ready = awaitSequencingReady();

        if (inFlightSequenced.size() > MAX_TRACKED_PRODUCERS / 2) {
            inFlightSequenced.values().removeIf(q -> { q.removeIf(f -> !inFlightIsLive(f)); return q.isEmpty(); });
        }

        List<ProposalRequest> keep = new ArrayList<>(drained.size());
        for (ProposalRequest req : drained) {
            if (req.producerId == 0 && !req.entryStamped) { keep.add(req); continue; }
            if (!ready) {
                req.future.completeExceptionally(new IOException("NOT_LEADER:" + (leaderId != null ? getLeaderAddress() : "UNKNOWN")));
                continue;
            }
            if (req.entryStamped) { dropDuplicateEntries(req, keep); continue; }
            long first = req.firstSequence, last = req.lastSequence();

            int stored = 0;
            while (stored < req.entries.size() && producerSequences.offsetOf(req.producerId, req.topic, first + stored) >= 0) stored++;
            if (stored == req.entries.size()) {
                req.future.complete(producerSequences.offsetOf(req.producerId, req.topic, first));
                continue;
            }

            var key = new ProducerSequenceTable.Key(req.producerId, req.topic);
            var inflight = inFlightSequenced.computeIfAbsent(key, k -> new java.util.ArrayDeque<>());
            inflight.removeIf(f -> !inFlightIsLive(f));
            InFlight covering = null;
            for (InFlight f : inflight) {
                if (f.firstSequence <= first && last <= f.lastSequence) { covering = f; break; }
            }
            if (covering != null) {
                final long delta = first - covering.firstSequence;
                @SuppressWarnings("unchecked") CompletableFuture<Long> original = (CompletableFuture<Long>) covering.future;
                original.whenComplete((base, ex) -> {
                    if (ex != null) req.future.completeExceptionally(ex);
                    else req.future.complete(base + delta);
                });
                continue;
            }

            ProposalRequest toSend = req;
            if (stored > 0) {
                CompletableFuture<Long> tail = new CompletableFuture<>();
                tail.whenComplete((base, ex) -> {
                    if (ex != null) req.future.completeExceptionally(ex);
                    else req.future.complete(base);
                });
                toSend = new ProposalRequest(req.topic, req.entries.subList(stored, req.entries.size()), tail, req.producerId, first + stored);
            }
            inflight.add(new InFlight(toSend.firstSequence, toSend.lastSequence(), drainEpoch, toSend.future));
            while (inflight.size() > 256) inflight.pollFirst();
            keep.add(toSend);
        }
        return keep;
    }

    private void aggregatorLoop() {
        logger.info("[{}] Proposal aggregator thread started", nodeId);
        while (running) {
            try {
                List<ProposalRequest> drained = new ArrayList<>(MAX_AGGREGATION_DRAIN);
                ProposalRequest first = proposalQueue.poll(AGGREGATOR_LINGER_MS, TimeUnit.MILLISECONDS);
                if (first == null) continue;
                drained.add(first);
                proposalQueue.drainTo(drained, MAX_AGGREGATION_DRAIN - 1);

                if (drained.isEmpty()) continue;

                if (state != RaftState.LEADER) {
                    IOException err = new IOException("NOT_LEADER:" + (leaderId != null ? getLeaderAddress() : "UNKNOWN"));
                    for (ProposalRequest req : drained) {
                        req.future.completeExceptionally(err);
                    }
                    continue;
                }

                drained = dropDuplicateSequences(drained);
                if (drained.isEmpty()) continue;

                Map<String, List<ProposalRequest>> byTopic = new LinkedHashMap<>();
                for (ProposalRequest req : drained) {
                    byTopic.computeIfAbsent(req.topic, k -> new ArrayList<>()).add(req);
                }

                class ChunkData {
                    String topic;
                    List<ProposalRequest> requests;
                    RaftEntry.Builder entryBuilder;
                    ProduceBatchRequest batchRequest;
                    int totalEntries;
                    int totalBytes;
                }
                List<ChunkData> preparedChunks = new ArrayList<>();

                for (var topicEntry : byTopic.entrySet()) {
                    String topic = topicEntry.getKey();
                    List<ProposalRequest> requests = topicEntry.getValue();

                    ProduceBatchRequest.Builder merged = ProduceBatchRequest.newBuilder().setTopic(topic);
                    int totalEntries = 0;
                    int currentBytes = 0;
                    List<ProposalRequest> currentChunk = new ArrayList<>();

                    for (ProposalRequest req : requests) {
                        int reqBytes = 0;
                        for (var e : req.entries) {
                            reqBytes += e.getPayload().size();
                        }

                        if (!currentChunk.isEmpty() && currentBytes + reqBytes > 4 * 1024 * 1024) {
                            ProduceBatchRequest built = merged.build();
                            ChunkData cd = new ChunkData();
                            cd.topic = topic;
                            cd.requests = currentChunk;
                            cd.batchRequest = built;
                            cd.entryBuilder = RaftEntry.newBuilder()
                                    .setTopic(topic)
                                    .setPayload(built.toByteString())
                                    .setCommandType(RaftCommandType.BATCH_MESSAGE);
                            cd.totalEntries = totalEntries;
                            cd.totalBytes = currentBytes;
                            preparedChunks.add(cd);

                            merged = ProduceBatchRequest.newBuilder().setTopic(topic);
                            totalEntries = 0;
                            currentBytes = 0;
                            currentChunk = new ArrayList<>();
                        }

                        merged.addAllEntries(req.entries);
                        totalEntries += req.entries.size();
                        currentBytes += reqBytes;
                        currentChunk.add(req);
                    }

                    if (!currentChunk.isEmpty()) {
                        ProduceBatchRequest built = merged.build();
                        ChunkData cd = new ChunkData();
                        cd.topic = topic;
                        cd.requests = currentChunk;
                        cd.batchRequest = built;
                        cd.entryBuilder = RaftEntry.newBuilder()
                                .setTopic(topic)
                                .setPayload(built.toByteString())
                                .setCommandType(RaftCommandType.BATCH_MESSAGE);
                        cd.totalEntries = totalEntries;
                        cd.totalBytes = currentBytes;
                        preparedChunks.add(cd);
                    }
                }

                long proposalTerm = -1;

                for (ChunkData cd : preparedChunks) {
                    lock.lock();
                    try {
                        if (state != RaftState.LEADER) {
                            IOException err = new IOException("NOT_LEADER:" + (leaderId != null ? getLeaderAddress() : "UNKNOWN"));
                            for (ProposalRequest req : cd.requests) {
                                req.future.completeExceptionally(err);
                            }
                        } else {
                            proposalTerm = currentTerm;
                            long index = uncommittedNextIndex;
                            try {
                                long baseOffset = (messageStore != null) ? messageStore.reserveOffsets(cd.totalEntries) : -1L;
                                RaftEntry entry = cd.entryBuilder
                                        .setTerm(proposalTerm)
                                        .setIndex(index)
                                        .setBaseOffset(baseOffset)
                                        .build();

                                pendingProposals.put(index, new AggregatedProposalState(proposalTerm, cd.requests, cd.batchRequest));
                                for (ProposalRequest r : cd.requests) {
                                    if (r.entryRefs != null) for (InFlight f : r.entryRefs) f.bind(index, proposalTerm);
                                    if (r.producerId != 0) {
                                        var q = inFlightSequenced.get(new ProducerSequenceTable.Key(r.producerId, r.topic));
                                        if (q != null) {
                                            for (var f : q) {
                                                if (f.future() == r.future) { f.bind(index, proposalTerm); break; }
                                            }
                                        }
                                    }
                                }
                                uncommittedNextIndex++;

                                if (shouldLog("aggregator-coalesce")) {
                                    logger.info("[{}] Aggregator coalesced {} proposals ({} entries, {} bytes) for topic '{}' into raft index {}",
                                            nodeId, cd.requests.size(), cd.totalEntries, cd.totalBytes, cd.topic, index);
                                }

                                List<RaftEntry> finalToAppend = java.util.Collections.singletonList(entry);
                                long finalProposalTerm = proposalTerm;
                                enqueueAppend(() -> appendLeaderEntries(finalProposalTerm, finalToAppend));
                            } catch (Throwable t) {
                                pendingProposals.remove(index);
                                if (uncommittedNextIndex == index + 1) {
                                    uncommittedNextIndex = index;
                                }
                                if (t instanceof InterruptedException) {
                                    Thread.currentThread().interrupt();
                                }
                                IOException err = new IOException("Failed to enqueue raft proposal: " + t.getMessage(), t);
                                for (ProposalRequest req : cd.requests) {
                                    req.future.completeExceptionally(err);
                                }
                            }
                        }
                    } finally {
                        lock.unlock();
                    }
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                logger.error("[{}] Aggregator loop error", nodeId, e);
            }
        }
        logger.info("[{}] Proposal aggregator thread stopped", nodeId);
    }

    /**
     * Atomic aggregator thread main loop. Drains the atomicProposalQueue, merges
     * multiple independent atomic requests (each with ≥2 topics) into a single
     * RaftEntry containing all topic slices concatenated per-topic.
     *
     * After commit, offsets are distributed to each constituent based on their
     * position within each topic's merged slice array — exactly like the plain
     * AggregatedProposalState pattern.
     */
    private void atomicAggregatorLoop() {
        logger.info("[{}] Atomic proposal aggregator thread started", nodeId);
        while (running) {
            try {
                List<AtomicProposalRequest> drained = new ArrayList<>(MAX_AGGREGATION_DRAIN);
                AtomicProposalRequest first = atomicProposalQueue.poll(AGGREGATOR_LINGER_MS, TimeUnit.MILLISECONDS);
                if (first == null) continue;
                drained.add(first);
                atomicProposalQueue.drainTo(drained, MAX_AGGREGATION_DRAIN - 1);

                if (drained.isEmpty()) continue;

                if (state != RaftState.LEADER) {
                    IOException err = new IOException("NOT_LEADER:" + (leaderId != null ? getLeaderAddress() : "UNKNOWN"));
                    for (AtomicProposalRequest req : drained) {
                        req.future.completeExceptionally(err);
                    }
                    continue;
                }

                drained = dropDuplicateAtomic(drained);
                if (drained.isEmpty()) continue;

                List<List<AtomicProposalRequest>> chunks = new ArrayList<>();
                List<AtomicProposalRequest> currentReqChunk = new ArrayList<>();
                int currentReqBytes = 0;
                
                for (AtomicProposalRequest req : drained) {
                    int reqBytes = 0;
                    for (var slice : req.slices) {
                        for (var e : slice.getEntriesList()) {
                            reqBytes += e.getPayload().size();
                        }
                    }
                    if (!currentReqChunk.isEmpty() && currentReqBytes + reqBytes > 4 * 1024 * 1024) {
                        chunks.add(currentReqChunk);
                        currentReqChunk = new ArrayList<>();
                        currentReqBytes = 0;
                    }
                    currentReqChunk.add(req);
                    currentReqBytes += reqBytes;
                }
                if (!currentReqChunk.isEmpty()) {
                    chunks.add(currentReqChunk);
                }

                for (List<AtomicProposalRequest> chunk : chunks) {
                    List<Map<String, Integer>> constituentStartPositions = new ArrayList<>(chunk.size());
                    for (int i = 0; i < chunk.size(); i++) {
                        constituentStartPositions.add(new LinkedHashMap<>());
                    }

                    Map<String, List<ProduceBatchRequest.BatchEntry>> mergedByTopic = new LinkedHashMap<>();

                    for (int i = 0; i < chunk.size(); i++) {
                        AtomicProposalRequest req = chunk.get(i);
                        Map<String, Integer> myPositions = constituentStartPositions.get(i);

                        for (AtomicBatchTopicSlice slice : req.slices) {
                            String topic = slice.getTopic();
                            List<ProduceBatchRequest.BatchEntry> mergedEntries =
                                    mergedByTopic.computeIfAbsent(topic, k -> new ArrayList<>());
                            if (!myPositions.containsKey(topic)) {
                                myPositions.put(topic, mergedEntries.size());
                            }
                            mergedEntries.addAll(slice.getEntriesList());
                        }
                    }

                    List<AtomicBatchTopicSlice> mergedSlices = new ArrayList<>();
                    for (Map.Entry<String, List<ProduceBatchRequest.BatchEntry>> entry : mergedByTopic.entrySet()) {
                        mergedSlices.add(AtomicBatchTopicSlice.newBuilder()
                                .setTopic(entry.getKey())
                                .addAllEntries(entry.getValue())
                                .build());
                    }

                    AtomicBatchRequest payload = AtomicBatchRequest.newBuilder()
                            .addAllSlices(mergedSlices)
                            .build();

                    String topicStr = mergedSlices.stream()
                            .map(AtomicBatchTopicSlice::getTopic)
                            .collect(java.util.stream.Collectors.joining(","));

                    RaftEntry.Builder entryBuilder = RaftEntry.newBuilder()
                            .setTopic(topicStr)
                            .setPayload(payload.toByteString())
                            .setCommandType(RaftCommandType.ATOMIC_BATCH);

                    long proposalTerm = -1;

                    lock.lock();
                    try {
                        if (state != RaftState.LEADER) {
                            IOException err = new IOException("NOT_LEADER:" + (leaderId != null ? getLeaderAddress() : "UNKNOWN"));
                            for (AtomicProposalRequest req : chunk) {
                                req.future.completeExceptionally(err);
                            }
                        } else {
                            proposalTerm = currentTerm;
                            long index = uncommittedNextIndex;
                            try {
                                int totalMessages = mergedSlices.stream().mapToInt(AtomicBatchTopicSlice::getEntriesCount).sum();
                                long baseOffset = (messageStore != null) ? messageStore.reserveOffsets(totalMessages) : -1L;
                                RaftEntry entry = entryBuilder
                                        .setTerm(proposalTerm)
                                        .setIndex(index)
                                        .setBaseOffset(baseOffset)
                                        .build();

                                pendingProposals.put(index,
                                        new AtomicAggregatedProposalState(proposalTerm, chunk, constituentStartPositions, payload));
                                for (AtomicProposalRequest r : chunk) {
                                    if (r.producerId == 0) continue;
                                    var q = inFlightAtomic.get(new ProducerSequenceTable.Key(r.producerId, ""));
                                    if (q != null) for (var f : q) if (f.future == r.future) { f.bind(index, proposalTerm); break; }
                                }
                                uncommittedNextIndex++;

                                if (shouldLog("atomic-aggregator-coalesce")) {
                                    logger.info("[{}] Atomic aggregator coalesced {} requests ({} topics) into raft index {}",
                                            nodeId, chunk.size(), mergedSlices.size(), index);
                                }

                                long finalProposalTerm = proposalTerm;
                                RaftEntry finalEntry = entry;
                                enqueueAppend(() -> appendLeaderEntries(finalProposalTerm,
                                        java.util.Collections.singletonList(finalEntry)));
                            } catch (Throwable t) {
                                pendingProposals.remove(index);
                                if (uncommittedNextIndex == index + 1) {
                                    uncommittedNextIndex = index;
                                }
                                if (t instanceof InterruptedException) {
                                    Thread.currentThread().interrupt();
                                }
                                IOException err = new IOException("Failed to enqueue atomic proposal: " + t.getMessage(), t);
                                for (AtomicProposalRequest req : chunk) {
                                    req.future.completeExceptionally(err);
                                }
                            }
                        }
                    } finally {
                        lock.unlock();
                    }
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                logger.error("[{}] Atomic aggregator loop error", nodeId, e);
            }
        }
        logger.info("[{}] Atomic proposal aggregator thread stopped", nodeId);
    }

    /**
     * Drain all pending proposals from the aggregation queue, completing each
     * future exceptionally with the given reason. Called during stepDown() and stop().
     */
    private void drainProposalQueue(String reason) {
        List<ProposalRequest> remaining = new ArrayList<>();
        proposalQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            IOException err = new IOException(reason);
            for (ProposalRequest req : remaining) {
                req.future.completeExceptionally(err);
            }
            logger.info("[{}] Drained {} proposals from aggregation queue: {}", nodeId, remaining.size(), reason);
        }
    }

    private void drainAtomicProposalQueue(String reason) {
        List<AtomicProposalRequest> remaining = new ArrayList<>();
        atomicProposalQueue.drainTo(remaining);
        if (!remaining.isEmpty()) {
            IOException err = new IOException(reason);
            for (AtomicProposalRequest req : remaining) {
                req.future.completeExceptionally(err);
            }
            logger.info("[{}] Drained {} atomic proposals from aggregation queue: {}", nodeId, remaining.size(), reason);
        }
    }

    public void stop() {
        running = false;

        interruptAndJoin(aggregatorThread, 2000);
        interruptAndJoin(atomicAggregatorThread, 2000);
        drainProposalQueue("Raft node shutting down");
        drainAtomicProposalQueue("Raft node shutting down");

        if (electionTimer != null) electionTimer.cancel(false);
        if (heartbeatTimer != null) heartbeatTimer.cancel(false);
        if (proposalCleanupTimer != null) proposalCleanupTimer.cancel(false);
        if (stateSaveTimer != null) stateSaveTimer.cancel(false);
        if (quorumCheckTimer != null) quorumCheckTimer.cancel(false);
        scheduler.shutdownNow();
        raftExecutor.shutdownNow();
        applyExecutor.shutdownNow();
        try {
            applyExecutor.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            // Clean shutdown: record how far we got so the next start has nothing to roll back or replay.
            if (appliedThrough > checkpointedIndex) {
                flushDurableState(appliedThrough);
            }
        } catch (Exception e) {
            logger.warn("[{}] Could not write final flush checkpoint: {}", nodeId, e.toString());
        }

        IOException shutdownErr = new IOException("Raft node shutting down");
        pendingProposals.values().forEach(ps -> failProposalConstituents(ps, shutdownErr));
        pendingProposals.clear();
        parsedPayloadCache.clear();

        try {
            raftLog.close();
        } catch (IOException e) {
            logger.error("[{}] Error closing raft log", nodeId, e);
        }
        logger.info("[{}] Raft node stopped", nodeId);
    }

    private void interruptAndJoin(Thread thread, long timeoutMs) {
        if (thread != null) {
            thread.interrupt();
            try { thread.join(timeoutMs); } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public RaftLog getRaftLog() {
        return raftLog;
    }

    /**
     * Register an RPC handler for sending RequestVote to a peer.
     */
    public void registerVoteHandler(String peerId, Function<RequestVoteRequest, RequestVoteResponse> handler) {
        voteRpcHandlers.put(peerId, handler);
    }

    /**
     * Register an RPC handler for sending AppendEntries to a peer.
     * Multiple handlers can be registered per peer to form a connection pool,
     * enabling pipelined replication with parallel RPCs.
     */
    public void registerAppendHandler(String peerId, Function<AppendEntriesRequest, AppendEntriesResponse> handler) {
        List<Function<AppendEntriesRequest, AppendEntriesResponse>> pool = 
            appendRpcHandlerPools.computeIfAbsent(peerId, k -> new CopyOnWriteArrayList<>());
        pool.add(handler);
    }

    /**
     * Register an RPC handler for sending PreVote to a peer.
     */
    public void registerPreVoteHandler(String peerId, Function<PreVoteRequest, PreVoteResponse> handler) {
        preVoteRpcHandlers.put(peerId, handler);
    }

    public void registerRequestTopicOffsetsHandler(String peerId, Function<RequestTopicOffsetsRequest, RequestTopicOffsetsResponse> handler) {
        requestTopicOffsetsRpcHandlers.put(peerId, handler);
    }

    public void registerIncrementalSnapshotChunkHandler(String peerId, Function<IncrementalSnapshotChunk, IncrementalSnapshotChunkResponse> handler) {
        incrementalSnapshotChunkRpcHandlers.put(peerId, handler);
    }

    public void registerIncrementalSnapshotDoneHandler(String peerId, Function<IncrementalSnapshotDoneRequest, IncrementalSnapshotDoneResponse> handler) {
        incrementalSnapshotDoneRpcHandlers.put(peerId, handler);
    }

    public void registerHeartbeatHandler(String peerId, Function<AppendEntriesRequest, AppendEntriesResponse> handler) {
        heartbeatRpcHandlers.put(peerId, handler);
    }



    private void resetElectionTimer() {
        lock.lock();
        try {
            if (electionTimer != null) {
                electionTimer.cancel(false);
            }
            long timeout;
            if (startupGrace) {
                timeout = ELECTION_TIMEOUT_MAX_MS * 3;
                startupGrace = false;
                logger.info("[{}] Startup grace: election timeout set to {}ms", nodeId, timeout);
            } else {
                timeout = ELECTION_TIMEOUT_MIN_MS +
                        ThreadLocalRandom.current().nextLong(ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS);
            }
            electionTimer = scheduler.schedule(this::startPreVote, timeout, TimeUnit.MILLISECONDS);
        } finally {
            lock.unlock();
        }
    }

    private void startPreVote() {
        lock.lock();
        long proposedTerm;
        long lastLogIndex;
        long lastLogTerm;
        try {
            if (!running) return;
            if (state == RaftState.LEADER) return;

            proposedTerm = currentTerm + 1;
            lastLogIndex = raftLog.getLastIndex();
            lastLogTerm = raftLog.getLastTerm();

            logger.info("[{}] Starting pre-vote for proposed term {}", nodeId, proposedTerm);
        } finally {
            lock.unlock();
        }

        PreVoteRequest request = PreVoteRequest.newBuilder()
                .setTerm(proposedTerm)
                .setCandidateId(nodeId)
                .setLastLogIndex(lastLogIndex)
                .setLastLogTerm(lastLogTerm)
                .build();

        int votesNeeded = (peers.size() + 1) / 2 + 1;
        AtomicLong votesReceived = new AtomicLong(1); // self-vote
        AtomicBoolean electionStarted = new AtomicBoolean(false);
        final long preVoteStartedAtMs = System.currentTimeMillis();
        final long termAtPreVoteStart = proposedTerm - 1;


        for (PeerAddress peer : peers) {
            AtomicBoolean preVoteInFlight = isPreVoteInFlight.computeIfAbsent(peer.id(), k -> new AtomicBoolean(false));
            if (!preVoteInFlight.compareAndSet(false, true)) {
                continue;
            }
            CompletableFuture.supplyAsync(() -> {
                try {
                    Function<PreVoteRequest, PreVoteResponse> handler = preVoteRpcHandlers.get(peer.id());
                    if (handler == null) return null;
                    return handler.apply(request);
                } catch (Exception e) {
                    return null;
                } finally {
                    preVoteInFlight.set(false);
                }
            }, raftExecutor).thenAcceptAsync(response -> {
                if (response == null) return;
                boolean shouldStartElection = false;
                lock.lock();
                try {
                    if (state == RaftState.LEADER || !running) return;

                    if (response.getTerm() > currentTerm) {
                        stepDown(response.getTerm());
                        return;
                    }

                    // A pre-vote reply can arrive late. If we have since heard from a leader (or the
                    // term moved on), the premise of this pre-vote -- "no live leader" -- is gone, and
                    // starting an election would needlessly depose a healthy leader.
                    if (currentTerm != termAtPreVoteStart || lastHeartbeatReceivedMs >= preVoteStartedAtMs) {
                        return;
                    }

                    if (response.getVoteGranted()) {
                        long votes = votesReceived.incrementAndGet();
                        logger.info("[{}] Received pre-vote from {} ({}/{})",
                                nodeId, peer.id(), votes, votesNeeded);
                        if (votes >= votesNeeded) {
                            if (electionStarted.compareAndSet(false, true)) {
                                logger.info("[{}] Pre-vote succeeded, starting real election", nodeId);
                                shouldStartElection = true;
                            }
                        }
                    }
                } finally {
                    lock.unlock();
                }
                if (shouldStartElection) {
                    startElection(proposedTerm);
                }
            }, raftExecutor);
        }

        resetElectionTimer();
    }


    private void startElection(long proposedTerm) {
        if (!running) return;

        long myTerm;
        RequestVoteRequest request;

        lock.lock();
        try {
            if (!running || state == RaftState.LEADER) return;

            if (currentTerm >= proposedTerm) {
                return;
            }

            electionStartNanos = System.nanoTime();
            currentTerm = proposedTerm;
            state = RaftState.CANDIDATE;
            votedFor = nodeId;
            leaderId = null;

            myTerm = currentTerm;

            logger.info("[{}] Starting election for term {}", nodeId, currentTerm);

            long lastLogIndex = raftLog.getLastIndex();
            long lastLogTerm = raftLog.getLastTerm();

            request = RequestVoteRequest.newBuilder()
                    .setTerm(currentTerm)
                    .setCandidateId(nodeId)
                    .setLastLogIndex(lastLogIndex)
                    .setLastLogTerm(lastLogTerm)
                    .build();
        } finally {
            lock.unlock();
        }

        if (!savePersistentState()) {
            logger.error("[{}] Could not record the vote for myself in term {}; not campaigning", nodeId, myTerm);
            resetElectionTimer();
            return;
        }
        resetElectionTimer();

        int votesNeeded = (peers.size() + 1) / 2 + 1;  
        AtomicLong votesReceived = new AtomicLong(1);   
        AtomicBoolean electionWon = new AtomicBoolean(false);


        for (PeerAddress peer : peers) {
            AtomicBoolean voteInFlight = isVoteInFlight.computeIfAbsent(peer.id(), k -> new AtomicBoolean(false));
            if (!voteInFlight.compareAndSet(false, true)) {
                continue;
            }
            CompletableFuture.supplyAsync(() -> {
                try {
                    Function<RequestVoteRequest, RequestVoteResponse> handler = voteRpcHandlers.get(peer.id());
                    if (handler == null) return null;
                    return handler.apply(request);
                } catch (Exception e) {
                    return null;
                } finally {
                    voteInFlight.set(false);
                }
            }, raftExecutor).thenAcceptAsync(response -> {
                if (response == null) return;
                lock.lock();
                try {
                    if (currentTerm != myTerm || state != RaftState.CANDIDATE) return;

                    if (response.getTerm() > currentTerm) {
                        stepDown(response.getTerm());
                        return;
                    }

                    if (response.getVoteGranted()) {
                        long votes = votesReceived.incrementAndGet();
                        logger.info("[{}] Received vote from {} ({}/{})", nodeId, peer.id(), votes, votesNeeded);
                        if (votes >= votesNeeded) {
                            if (electionWon.compareAndSet(false, true)) {
                                becomeLeader();
                            }
                        }
                    }
                } finally {
                    lock.unlock();
                }
            }, raftExecutor);
        }
    }

    /**
     * Transition to LEADER: reset peer tracking, start heartbeats.
     */
    private void becomeLeader() {
        state = RaftState.LEADER;
        leaderId = nodeId;

        long electionDuration = recordElectionDuration(true);

        long lastLogIndex = raftLog.getLastIndex();
        uncommittedNextIndex = lastLogIndex + 1;
        for (PeerAddress peer : peers) {
            nextIndex.put(peer.id(), lastLogIndex + 1);
            matchIndex.put(peer.id(), 0L);
            lastContactTime.put(peer.id(), System.currentTimeMillis());
            peerPipelineState.put(peer.id(), new PeerReplicationState());
            snapshotInProgress.put(peer.id(), false);
        }

        if (electionTimer != null) electionTimer.cancel(false);
        if (quorumCheckTimer != null) quorumCheckTimer.cancel(false);

        syncMessageStoreOffset(lastLogIndex);

        logger.info("[{}] ★ Became LEADER for term {} (lastLogIndex={}, electionMs={})",
            nodeId, currentTerm, lastLogIndex, electionDuration);
        ClusterEventBuffer.emitElection(String.format("Broker-%s became LEADER for term %d", nodeId, currentTerm));

        appendLeaderNoop();

        sendHeartbeats();

        heartbeatTimer = scheduler.scheduleAtFixedRate(
                this::sendHeartbeats, HEARTBEAT_INTERVAL_MS, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);
        
        long quorumCheckIntervalMs = ELECTION_TIMEOUT_MAX_MS * 3;
        quorumCheckTimer = scheduler.scheduleAtFixedRate(
                this::checkQuorum, quorumCheckIntervalMs, quorumCheckIntervalMs, TimeUnit.MILLISECONDS);
    }

    /**
     * A leader may only commit entries from its own term by counting replicas (Raft §5.4.2), which
     * is also what commits any earlier-term entries preceding them. Without an entry in the new
     * term, entries inherited from a previous leader would stay uncommitted until a client
     * happens to write. Append a no-op right after election. Called with {@link #lock} held.
     */
    private void appendLeaderNoop() {
        leaderNoopIndex = Long.MAX_VALUE;
        long term = currentTerm;
        long index = uncommittedNextIndex++;
        RaftEntry noop = RaftEntry.newBuilder()
                .setTerm(term)
                .setIndex(index)
                .setCommandType(RaftCommandType.NOOP)
                .build();
        if (!logAppenderQueue.offer(() -> appendLeaderEntries(term, java.util.Collections.singletonList(noop)))) {
            uncommittedNextIndex = index; // queue full; nothing consumed
            leaderNoopIndex = 0;
            logger.warn("[{}] Could not queue leader no-op (appender queue full)", nodeId);
        } else {
            leaderNoopIndex = index;
        }
    }

    /**
     * Sync the MessageStore global offset with the highest uncommitted physical offset
     * to prevent offset overlap when a new leader takes over with uncommitted entries.
     */
    private void syncMessageStoreOffset(long lastLogIndex) {
        if (messageStore == null) return;
        for (long idx = lastLogIndex; idx > commitIndex; idx--) {
            com.drmq.protocol.RaftEntry e = raftLog.getEntry(idx);
            if (e == null || e.getBaseOffset() < 0) continue;
            try {
                long total = countEntryMessages(e);
                if (total > 0) {
                    messageStore.updateGlobalOffset(e.getBaseOffset() + total);
                    logger.info("[{}] Synchronized MessageStore globalOffset to {} based on uncommitted Raft entry {}",
                            nodeId, e.getBaseOffset() + total, idx);
                    return;
                }
            } catch (Exception ex) {
                logger.warn("[{}] Failed to parse uncommitted Raft entry {} during offset sync", nodeId, idx, ex);
            }
        }
    }

    private long countEntryMessages(com.drmq.protocol.RaftEntry e) throws Exception {
        return switch (e.getCommandType()) {
            case BATCH_MESSAGE -> com.drmq.protocol.ProduceBatchRequest.parseFrom(e.getPayload()).getEntriesCount();
            case ATOMIC_BATCH -> com.drmq.protocol.AtomicBatchRequest.parseFrom(e.getPayload()).getSlicesList().stream()
                    .mapToInt(com.drmq.protocol.AtomicBatchTopicSlice::getEntriesCount).sum();
            case MESSAGE -> 1;
            default -> 0;
        };
    }


    /**
     * Acquire the node lock and step down. For callers that do not already hold it
     * (e.g. the log appender thread).
     */
    private void stepDownLocked(long newTerm) {
        lock.lock();
        try {
            stepDown(newTerm);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Revert to FOLLOWER. Must be called with {@link #lock} held.
     *
     * The term never moves backwards, and {@code votedFor} is only cleared when the term
     * actually advances: clearing it within the same term would let this node vote a second
     * time in that term and break election safety.
     */
    private void stepDown(long newTerm) {
        if (newTerm < currentTerm) {
            logger.debug("[{}] Ignoring stale stepDown to term {} (current term {})", nodeId, newTerm, currentTerm);
            newTerm = currentTerm;
        }
        boolean wasCandidate = state == RaftState.CANDIDATE;
        long oldTerm = currentTerm;
        logger.info("[{}] Stepping down: term {} → {}", nodeId, oldTerm, newTerm);
        ClusterEventBuffer.emitElection(String.format("Broker-%s stepped down to term %d", nodeId, newTerm));
        if (newTerm > currentTerm) {
            currentTerm = newTerm;
            votedFor = null;
        }
        state = RaftState.FOLLOWER;
        leaderId = null;
        stateSaveNeeded = true;

        String reason = "Lost leadership at term " + oldTerm + "; stepped down to term " + newTerm;
        drainProposalQueue(reason);
        drainAtomicProposalQueue(reason);

        IOException err = new IOException(reason);
        pendingProposals.values().stream()
                .filter(ps -> ps.term == oldTerm)
                .forEach(ps -> failProposalConstituents(ps, err));

        if (wasCandidate) {
            recordElectionDuration(false);
        }

        if (heartbeatTimer != null) heartbeatTimer.cancel(false);
        if (quorumCheckTimer != null) quorumCheckTimer.cancel(false);
        resetElectionTimer();
    }

    /**
     * Check if the leader has successfully communicated with a majority
     * of the cluster in the last timeout window. Step down if lost.
     */
    private void checkQuorum() {
        lock.lock();
        try {
            if (state != RaftState.LEADER) return;

            long now = System.currentTimeMillis();
            long quorumWindow = ELECTION_TIMEOUT_MAX_MS * 3;
            int activePeers = 1; 

            for (PeerAddress peer : peers) {
                if (snapshotInProgress.getOrDefault(peer.id(), false)) {
                    activePeers++;
                    continue;
                }
                Long lastContact = lastContactTime.get(peer.id());
                if (lastContact != null && (now - lastContact) <= quorumWindow) {
                    activePeers++;
                }
            }

            int majority = (peers.size() + 1) / 2 + 1;
            if (activePeers < majority) {
                logger.warn("[{}] Lost quorum (active: {}, majority: {}). Stepping down to FOLLOWER.",
                        nodeId, activePeers, majority);
                stepDown(currentTerm); 
            }
        } finally {
            lock.unlock();
        }
    }

    //  Heartbeats & Replication 
    /**
     * Leader sends AppendEntries (heartbeat or data) to all peers.
     * Uses pipelined replication: multiple RPCs can be in flight per peer simultaneously.
     */
    private void sendHeartbeats() {
        if (state != RaftState.LEADER || !running) return;

        for (PeerAddress peer : peers) {
            if (snapshotInProgress.getOrDefault(peer.id(), false)) {
                AtomicBoolean heartbeatInFlight = isHeartbeatInFlight.computeIfAbsent(peer.id(), k -> new AtomicBoolean(false));
                if (heartbeatInFlight.compareAndSet(false, true)) {
                    CompletableFuture.runAsync(() -> {
                        try {
                            sendLightweightHeartbeat(peer);
                        } finally {
                            heartbeatInFlight.set(false);
                        }
                    }, raftExecutor);
                }
            } else {
                PeerReplicationState pState = peerPipelineState.get(peer.id());
                if (pState != null && pState.pipelineSlots.availablePermits() > 0
                        && pState.pipelineFillScheduled.compareAndSet(false, true)) {
                    CompletableFuture.runAsync(() -> {
                        try {
                            pipelinedReplicateTo(peer);
                        } finally {
                            pState.pipelineFillScheduled.set(false);
                        }
                    }, raftExecutor);
                }
            }
        }
    }

    /**
     * Pick a handler from the connection pool for a peer, round-robin style.
     */
    private Function<AppendEntriesRequest, AppendEntriesResponse> pickHandler(String peerId, PeerReplicationState pState) {
        List<Function<AppendEntriesRequest, AppendEntriesResponse>> pool = appendRpcHandlerPools.get(peerId);
        if (pool == null || pool.isEmpty()) return null;
        int idx = Math.abs(pState.connectionRoundRobin.getAndIncrement()) % pool.size();
        return pool.get(idx);
    }

    private void sendLightweightHeartbeat(PeerAddress peer) {
        long peerNextIndex;
        long prevLogIndex;
        long prevLogTerm = 0;
        long currentTermLocal;
        long commitIndexLocal;
        
        lock.lock();
        try {
            if (state != RaftState.LEADER) return;
            currentTermLocal = currentTerm;
            commitIndexLocal = commitIndex;
            peerNextIndex = nextIndex.getOrDefault(peer.id(), raftLog.getLastIndex() + 1);
            prevLogIndex = peerNextIndex - 1;
            
            if (prevLogIndex > 0 && prevLogIndex >= raftLog.getStartIndex() && prevLogIndex <= raftLog.getLastIndex()) {
                prevLogTerm = raftLog.getTermAt(prevLogIndex);
            } else if (prevLogIndex == lastApplied && lastApplied > 0) {
                prevLogTerm = lastAppliedTerm;
            }
        } finally {
            lock.unlock();
        }

        AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                .setTerm(currentTermLocal)
                .setLeaderId(nodeId)
                .setPrevLogIndex(prevLogIndex)
                .setPrevLogTerm(prevLogTerm)
                .setLeaderCommit(commitIndexLocal)
                .build();

        Function<AppendEntriesRequest, AppendEntriesResponse> handler = heartbeatRpcHandlers.get(peer.id());
        if (handler != null) {
            try {
                AppendEntriesResponse response = handler.apply(request);
                if (response != null) {
                    handleHeartbeatResponse(peer, currentTermLocal, peerNextIndex, response);
                }
            } catch (Exception ignored) {
            }
        }
    }

    /**
     * Process the reply to an empty AppendEntries. A heartbeat reply must be treated like any
     * other AppendEntries reply: a higher term deposes us, and only a reply from a peer that
     * still accepts our term counts as contact for the quorum check. A log-mismatch rejection
     * rewinds nextIndex so that an idle follower with a divergent log is repaired.
     */
    private void handleHeartbeatResponse(PeerAddress peer, long sentTerm, long sentNextIndex,
                                         AppendEntriesResponse response) {
        lock.lock();
        try {
            if (state != RaftState.LEADER || currentTerm != sentTerm) return;

            if (response.getTerm() > currentTerm) {
                stepDown(response.getTerm());
                return;
            }

            lastContactTime.put(peer.id(), System.currentTimeMillis());

            if (!response.getSuccess() && !snapshotInProgress.getOrDefault(peer.id(), false)) {
                long curNext = nextIndex.getOrDefault(peer.id(), sentNextIndex);
                if (curNext == sentNextIndex) {
                    long rewound = Math.min(sentNextIndex - 1, response.getMatchIndex() + 1);
                    nextIndex.put(peer.id(), Math.max(1, rewound));
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private void pipelinedReplicateTo(PeerAddress peer) {
        PeerReplicationState pState = peerPipelineState.get(peer.id());
        if (pState == null) return;
        while (state == RaftState.LEADER && running) {
            if (!pState.pipelineSlots.tryAcquire()) break;

            boolean needsSnapshot = false;
            long peerNextIndex;
            long prevLogIndex;
            long currentTermLocal;
            long commitIndexLocal;
            String leaderIdLocal;

            lock.lock();
            try {
                if (state != RaftState.LEADER) {
                    pState.pipelineSlots.release();
                    return;
                }
                if (snapshotInProgress.getOrDefault(peer.id(), false)) {
                    pState.pipelineSlots.release();
                    return;
                }

                peerNextIndex = nextIndex.getOrDefault(peer.id(), raftLog.getLastIndex() + 1);
                prevLogIndex = peerNextIndex - 1;

                if (peerNextIndex < raftLog.getStartIndex()) {
                    needsSnapshot = true;
                    snapshotInProgress.put(peer.id(), true);
                    pState.pipelineSlots.release();
                    CompletableFuture.runAsync(() -> syncFollowerTier2(peer), snapshotExecutor);
                    return;
                }
                if (peerNextIndex > raftLog.getLastIndex()) {
                    pState.pipelineSlots.release();                   
                    CompletableFuture.runAsync(() -> sendLightweightHeartbeat(peer), raftExecutor);
                    return;
                }

                currentTermLocal = currentTerm;
                commitIndexLocal = commitIndex;
                leaderIdLocal = nodeId;
            } finally {
                lock.unlock();
            }
            long prevLogTerm = raftLog.getTermAt(prevLogIndex);
            List<RaftEntry> entries = raftLog.getEntriesFrom(peerNextIndex);
            if (entries.isEmpty()) {
                pState.pipelineSlots.release();
                CompletableFuture.runAsync(() -> sendLightweightHeartbeat(peer), raftExecutor);
                return;
            }
            long lastSentIndex = entries.get(entries.size() - 1).getIndex();
            lock.lock();
            try {
                if (state != RaftState.LEADER) {
                    pState.pipelineSlots.release();
                    return;
                }
                nextIndex.put(peer.id(), lastSentIndex + 1);
            } finally {
                lock.unlock();
            }

            AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                    .setTerm(currentTermLocal)
                    .setLeaderId(leaderIdLocal)
                    .setPrevLogIndex(prevLogIndex)
                    .setPrevLogTerm(prevLogTerm)
                    .addAllEntries(entries)
                    .setLeaderCommit(commitIndexLocal)
                    .build();

            Function<AppendEntriesRequest, AppendEntriesResponse> handler = pickHandler(peer.id(), pState);
            if (handler == null) {
                lock.lock();
                try {
                    long curNext = nextIndex.getOrDefault(peer.id(), lastSentIndex + 1);
                    if (curNext == lastSentIndex + 1) {
                        nextIndex.put(peer.id(), peerNextIndex);
                    }
                } finally {
                    lock.unlock();
                }
                pState.pipelineSlots.release();
                return;
            }

            final long capturedPeerNextIndex = peerNextIndex;
            CompletableFuture.runAsync(() -> {
                try {
                    AppendEntriesResponse response = handler.apply(request);
                    lastContactTime.put(peer.id(), System.currentTimeMillis());

                    lock.lock();
                    try {
                        if (state != RaftState.LEADER) return;

                        if (response.getTerm() > currentTerm) {
                            stepDown(response.getTerm());
                            return;
                        }

                        if (response.getSuccess()) {
                            long currentMatch = matchIndex.getOrDefault(peer.id(), 0L);
                            if (response.getMatchIndex() > currentMatch) {
                                matchIndex.put(peer.id(), response.getMatchIndex());
                            }
                            advanceCommitIndex();
                        } else {
                            long currentNext = nextIndex.getOrDefault(peer.id(), 1L);
                            long rolledBack = Math.min(currentNext, capturedPeerNextIndex);
                            long supposedNextIndex = Math.min(rolledBack - 1, response.getMatchIndex() + 1);
                            nextIndex.put(peer.id(), Math.max(1, supposedNextIndex));
                            if (shouldLog("backtrack_" + peer.id())) {
                                logger.debug("[{}] Pipelined AppendEntries to {} rejected, rolling back nextIndex to {}",
                                        nodeId, peer.id(), nextIndex.get(peer.id()));
                            }
                        }
                    } finally {
                        lock.unlock();
                    }
                } catch (Exception e) {
                    lock.lock();
                    try {
                        long curNext = nextIndex.getOrDefault(peer.id(), capturedPeerNextIndex);
                        if (curNext > capturedPeerNextIndex) {
                            nextIndex.put(peer.id(), capturedPeerNextIndex);
                        }
                    } finally {
                        lock.unlock();
                    }
                    if (shouldLog("append_failure_" + peer.id())) {
                        logger.debug("[{}] Pipelined AppendEntries to {} failed: {}", nodeId, peer.id(), e.getMessage());
                    }
                } finally {
                    pState.pipelineSlots.release();
                    if (state == RaftState.LEADER) {
                        long lastIdx = raftLog.getLastIndex();
                        long peerNext = nextIndex.getOrDefault(peer.id(), lastIdx + 1);
                        if (peerNext <= lastIdx && pState.pipelineFillScheduled.compareAndSet(false, true)) {
                            CompletableFuture.runAsync(() -> {
                                try {
                                    pipelinedReplicateTo(peer);
                                } finally {
                                    pState.pipelineFillScheduled.set(false);
                                }
                            }, raftExecutor);
                        }
                    }
                }
            }, raftExecutor);
        }
    }

    private void syncFollowerTier2(PeerAddress peer) {
        long term;
        lock.lock();
        try {
            if (state != RaftState.LEADER) {
                // The caller marked this peer as snapshotting; clear it or replication to the
                // peer would stay disabled (and the peer counted as live) forever.
                snapshotInProgress.put(peer.id(), false);
                return;
            }
            term = currentTerm;
        } finally {
            lock.unlock();
        }

        snapshotInProgress.put(peer.id(), true);
        try {
            Function<RequestTopicOffsetsRequest, RequestTopicOffsetsResponse> offsetHandler = requestTopicOffsetsRpcHandlers.get(peer.id());
            if (offsetHandler == null) return;

            RequestTopicOffsetsRequest req = RequestTopicOffsetsRequest.newBuilder()
                    .setTerm(term)
                    .setLeaderId(nodeId)
                    .build();
            RequestTopicOffsetsResponse offsetResp = offsetHandler.apply(req);

            if (offsetResp.getTerm() > term) {
                lock.lock();
                try {
                    stepDown(offsetResp.getTerm());
                } finally {
                    lock.unlock();
                }
                return;
            }

            Map<String, Long> followerOffsets = offsetResp.getTopicOffsetsMap();

            Function<IncrementalSnapshotChunk, IncrementalSnapshotChunkResponse> chunkHandler = incrementalSnapshotChunkRpcHandlers.get(peer.id());
            Function<IncrementalSnapshotDoneRequest, IncrementalSnapshotDoneResponse> doneHandler = incrementalSnapshotDoneRpcHandlers.get(peer.id());

            if (chunkHandler == null || doneHandler == null) return;
            CompletableFuture<SnapshotManager.SnapshotManifest> manifestFuture = new java.util.concurrent.CompletableFuture<>();
            applyExecutor.execute(() -> {
                try {
                    SnapshotManager.SnapshotManifest manifest = snapshotManager.freezeSnapshot(lastApplied, lastAppliedTerm,
                            followerOffsets, exportProducerSequences(), exportDeliveryCounts());
                    manifestFuture.complete(manifest);
                } catch (Exception e) {
                    manifestFuture.completeExceptionally(e);
                }
            });
            SnapshotManager.SnapshotManifest manifest = manifestFuture.join();
            snapshotPinIndex.put(peer.id(), manifest.snapshotIndex);

            snapshotManager.streamIncrementalSegments(
                    manifest,
                    term,
                    nodeId,
                    peer,
                    chunkHandler,
                    doneHandler
            );
            lock.lock();
            try {
                if (state == RaftState.LEADER) {
                    long logStart = raftLog.getStartIndex();
                    long newNextIndex = Math.max(manifest.snapshotIndex + 1, logStart);
                    nextIndex.put(peer.id(), newNextIndex);
                    matchIndex.put(peer.id(), manifest.snapshotIndex);
                    logger.info("[{}] Set nextIndex for {} to {} after successful Tier 2 sync", nodeId, peer.id(), newNextIndex);
                    ClusterEventBuffer.emitSnapshot(String.format("Broker-%s installed Tier 2 sync successfully", peer.id()), peer.id());
                }
            } finally {
                lock.unlock();
            }

        } catch (Exception e) {
            logger.debug("[{}] Tier 2 Sync to {} failed: {}", nodeId, peer.id(), e.getMessage());
        } finally {
            snapshotPinIndex.remove(peer.id());
            snapshotInProgress.put(peer.id(), false);
        }
    }

    private void advanceCommitIndex() {
        long lastIndex = raftLog.getLastIndex();
        for (long n = lastIndex; n > commitIndex; n--) {
            if (raftLog.getTermAt(n) != currentTerm) continue;

            int replicaCount = 1; 
            for (PeerAddress peer : peers) {
                if (matchIndex.getOrDefault(peer.id(), 0L) >= n) {
                    replicaCount++;
                }
            }

            int majority = (peers.size() + 1) / 2 + 1;
            if (replicaCount >= majority) {
                commitIndex = n;
                logger.info("[{}] Advanced commitIndex to {}", nodeId, commitIndex);
                applyCommitted();
                return;
            }
        }
    }

    /**
     * Apply committed but unapplied entries to the state machine.
     * Also completes the CompletableFuture created in propose(), which
     * unblocks the client thread that is waiting for Raft commitment.
     */
    private void applyCommitted() {
        applyExecutor.execute(() -> {
            boolean applied = false;
            boolean failed = false;

            while (lastApplied < commitIndex) {
                long startIdx = lastApplied + 1;
                long endIdx = Math.min(commitIndex, startIdx + 50);
                
                preDeserializeChunk(startIdx, endIdx);

                for (long chunkIdx = startIdx; chunkIdx <= endIdx; chunkIdx++) {
                    RaftEntry entry = raftLog.getEntry(chunkIdx);
                    if (entry == null) {
                        // Do NOT advance lastApplied: skipping an unreadable entry would
                        // silently diverge this replica. It is retried on the next apply pass.
                        logger.error("[{}] Missing raft entry at index {} during apply", nodeId, chunkIdx);
                        failed = true;
                        break;
                    }
                    lastApplied = chunkIdx;
                    applied = true;
                    lastAppliedTerm = entry.getTerm();

                    ApplyResult result = applyEntryToStore(entry);
                    appliedThrough = chunkIdx;
                    try {
                        completeProposalFutures(result);
                    } catch (RuntimeException e) {
                        // The entry is already applied; a failure completing client futures
                        // must not abort the apply loop.
                        logger.error("[{}] Failed to complete proposal futures for index {}", nodeId, chunkIdx, e);
                    }
                }
                if (failed) break;
            }

            if (applied) {
                stateSaveNeeded = true;
                tryCompactLog();
                maybeCheckpoint();
            }
        });
    }

    /**
     * Result of applying a single Raft entry to the state machine.
     */
    private static class ApplyResult {
        final long completionValue;
        final Map<String, Long> atomicBatchBaseOffsets;
        final boolean succeeded;
        final Exception exception;

        ApplyResult(long completionValue, Map<String, Long> atomicBatchBaseOffsets) {
            this.completionValue = completionValue;
            this.atomicBatchBaseOffsets = atomicBatchBaseOffsets;
            this.succeeded = true;
            this.exception = null;
        }

        ApplyResult(Exception exception) {
            this.completionValue = -1;
            this.atomicBatchBaseOffsets = null;
            this.succeeded = false;
            this.exception = exception;
        }
    }

    /**
     * Parallel pre-deserialization pass over pending committed entries.
     * Populates parsedPayloadCache so the sequential apply loop can skip deserialization.
     */
    private void preDeserializeChunk(long startIdx, long endIdx) {
        java.util.stream.LongStream.rangeClosed(startIdx, endIdx).parallel().forEach(idx -> {
            if (!parsedPayloadCache.containsKey(idx)) {
                ProposalState ps = pendingProposals.get(idx);
                if (ps instanceof AggregatedProposalState aps && aps.batchRequest != null) {
                    parsedPayloadCache.put(idx, aps.batchRequest);
                } else if (ps instanceof AtomicAggregatedProposalState aaps && aaps.atomicBatchRequest != null) {
                    parsedPayloadCache.put(idx, aaps.atomicBatchRequest);
                } else {
                    RaftEntry entry = raftLog.getEntry(idx);
                    if (entry != null) {
                        try {
                            if (entry.getCommandType() == RaftCommandType.BATCH_MESSAGE) {
                                parsedPayloadCache.put(idx, ProduceBatchRequest.parseFrom(entry.getPayload()));
                            } else if (entry.getCommandType() == RaftCommandType.ATOMIC_BATCH) {
                                parsedPayloadCache.put(idx, com.drmq.protocol.AtomicBatchRequest.parseFrom(entry.getPayload()));
                            }
                        } catch (Exception e) {
                            logger.warn("[{}] Pre-deserialization failed for raft index {}: {}", nodeId, idx, e.getMessage());
                        }
                    }
                }
            }
        });
    }

    /**
     * Apply a single Raft entry to the state machine (MessageStore / OffsetManager).
     * Returns the completion value and any atomic batch base offsets.
     */
    private ApplyResult applyEntryToStore(RaftEntry entry) {
        try {
            return switch (entry.getCommandType()) {
                case DELIVERY_COUNT -> {
                    if (entry.hasConsumerGroup() && entry.hasOffsetValue() && entry.hasDeliveryCount()) {
                        recordDeliveryCount(entry.getConsumerGroup(), entry.getTopic(), entry.getOffsetValue(), (int) entry.getDeliveryCount());
                    }
                    yield new ApplyResult(lastApplied, null);
                }
                case OFFSET_COMMIT -> {
                    if (offsetManager != null && entry.hasConsumerGroup() && entry.hasOffsetValue()) {
                        offsetManager.commit(entry.getConsumerGroup(), entry.getTopic(), entry.getOffsetValue());
                        pruneDeliveryCounts(entry.getConsumerGroup(), entry.getTopic(), entry.getOffsetValue());
                        logger.debug("[{}] Applied offset commit: group={}, topic={}, offset={}",
                                nodeId, entry.getConsumerGroup(), entry.getTopic(), entry.getOffsetValue());
                    }
                    yield new ApplyResult(lastApplied, null);
                }
                case BATCH_MESSAGE -> {
                    Object cached = parsedPayloadCache.remove(lastApplied);
                    ProduceBatchRequest batchRequest = (cached instanceof ProduceBatchRequest pbr)
                            ? pbr : ProduceBatchRequest.parseFrom(entry.getPayload());
                    long baseOffset = messageStore.appendBatch(entry.getTopic(), batchRequest.getEntriesList(), lastApplied, entry.getBaseOffset());
                    for (int i = 0; i < batchRequest.getEntriesCount(); i++) {
                        var be = batchRequest.getEntries(i);
                        if (be.getProducerId() != 0) {
                            producerSequences.recordApplied(be.getProducerId(), entry.getTopic(), be.getSequence(), baseOffset + i, lastApplied);
                        }
                    }
                    logger.debug("[{}] Applied raft batch entry {} to MessageStore (topic={}, count={})",
                            nodeId, lastApplied, entry.getTopic(), batchRequest.getEntriesCount());
                    yield new ApplyResult(baseOffset, null);
                }
                case ATOMIC_BATCH -> {
                    Object cached = parsedPayloadCache.remove(lastApplied);
                    com.drmq.protocol.AtomicBatchRequest req = (cached instanceof com.drmq.protocol.AtomicBatchRequest abr)
                            ? abr : com.drmq.protocol.AtomicBatchRequest.parseFrom(entry.getPayload());
                    Map<String, Long> baseOffsets = messageStore.appendAtomicBatch(req.getSlicesList(), lastApplied, entry.getBaseOffset());
                    for (var slice : req.getSlicesList()) {
                        Long base = baseOffsets.get(slice.getTopic());
                        if (base == null) continue;
                        for (int i = 0; i < slice.getEntriesCount(); i++) {
                            var be = slice.getEntries(i);
                            if (be.getProducerId() != 0) {
                                producerSequences.recordApplied(be.getProducerId(), slice.getTopic(), be.getSequence(), base + i, lastApplied);
                            }
                        }
                    }
                    logger.debug("[{}] Applied ATOMIC_BATCH entry {} to {} topics: {}",
                            nodeId, lastApplied, req.getSlicesCount(), baseOffsets.keySet());
                    yield new ApplyResult(lastApplied, baseOffsets);
                }
                case NOOP -> new ApplyResult(lastApplied, null);
                default -> {
                    long msgOffset = messageStore.append(
                            entry.getTopic(), entry.getPayload(),
                            entry.hasKey() ? entry.getKey() : null,
                            entry.getTimestamp(), lastApplied, entry.getBaseOffset());
                    logger.debug("[{}] Applied raft entry {} to MessageStore (topic={})",
                            nodeId, lastApplied, entry.getTopic());
                    yield new ApplyResult(msgOffset, null);
                }
            };
        } catch (IllegalArgumentException e) {
            // Invalid input (bad topic name, oversized record) is rejected identically on every node, so
            // skipping the entry keeps the replicas consistent. Panicking here would take the whole cluster
            // down, and again on every restart, because the committed entry replays.
            logger.error("[{}] Rejecting raft entry {} (type={}, topic={}): {}",
                    nodeId, lastApplied, entry.getCommandType(), entry.getTopic(), e.getMessage());
            return new ApplyResult(e);
        } catch (Exception e) {
            if (!running) {
                logger.warn("[{}] Stopped while applying entry {} (type={}); it is applied again on the next start",
                        nodeId, lastApplied, entry.getCommandType());
                throw new IllegalStateException("Stopped while applying entry " + lastApplied, e);
            }
            logger.error("FATAL: [{}] Failed to apply entry {} (type={}) to MessageStore. Panicking to avoid becoming a zombie node!",
                    nodeId, lastApplied, entry.getCommandType(), e);
            if (System.getProperty("drmq.test.mode") != null) {
                running = false;
                throw new IllegalStateException("Simulated panic", e);
            } else {
                System.exit(1);
            }
            return new ApplyResult(e); 
        }
    }

    /**
     * Complete pending proposal futures after an entry has been applied to the state machine.
     */
    private void completeProposalFutures(ApplyResult result) {
        ProposalState ps = pendingProposals.get(lastApplied);
        if (ps == null) return;

        pendingProposals.remove(lastApplied);

        if (ps.term != currentTerm) {
            logger.warn("[{}] Discarding future for entry {} (was term {}, now term {})",
                    nodeId, lastApplied, ps.term, currentTerm);
            failProposalConstituents(ps, new IOException("Term mismatch: entry term " + ps.term + " != current " + currentTerm));
            return;
        }

        if (!result.succeeded) {
            IOException failure = result.exception != null
                    ? new IOException(result.exception)
                    : new IOException("Failed to apply entry " + lastApplied);
            failProposalConstituents(ps, failure);
            return;
        }
        if (ps instanceof AtomicAggregatedProposalState aaps) {
            completeAtomicProposal(aaps, result);
        } else if (ps instanceof AggregatedProposalState aps) {
            completeAggregatedProposal(aps, result);
        } else {
            ps.future.complete(result.completionValue);
            logger.debug("[{}] Completed proposal for entry index {} (term={})",
                    nodeId, lastApplied, ps.term);
        }
    }

    private void completeAtomicProposal(AtomicAggregatedProposalState aaps, ApplyResult result) {
        Map<String, Long> baseOffsets = result.atomicBatchBaseOffsets != null
                ? result.atomicBatchBaseOffsets : new java.util.LinkedHashMap<>();
        for (int i = 0; i < aaps.constituents.size(); i++) {
            AtomicProposalRequest req = aaps.constituents.get(i);
            Map<String, Integer> positions = aaps.constituentStartPositions.get(i);
            Map<String, Long> offsets = new java.util.LinkedHashMap<>();
            for (AtomicBatchTopicSlice slice : req.slices) {
                String topic = slice.getTopic();
                Long base = baseOffsets.get(topic);
                Integer pos = positions.get(topic);
                if (base != null && pos != null) {
                    offsets.put(topic, base + pos);
                }
            }
            req.future.complete(offsets);
        }
        aaps.future.complete(result.completionValue);
        logger.debug("[{}] Completed atomic aggregated proposal for entry index {} ({} constituents, term={})",
                nodeId, lastApplied, aaps.constituents.size(), aaps.term);
    }

    private void completeAggregatedProposal(AggregatedProposalState aps, ApplyResult result) {
        long offset = result.completionValue;
        for (ProposalRequest req : aps.constituents) {
            req.future.complete(offset);
            offset += req.entries.size();
        }
        aps.future.complete(result.completionValue);
        logger.debug("[{}] Completed aggregated proposal for entry index {} ({} constituents, term={})",
                nodeId, lastApplied, aps.constituents.size(), aps.term);
    }


    private void tryCompactLog() {
        long retentionLimit = lastApplied - (raftCompactThreshold * 2);
        long safeCompactIndex;

        if (isLeader()) {
            long minMatchIndex = lastApplied;
            for (long idx : matchIndex.values()) {
                minMatchIndex = Math.min(minMatchIndex, idx);
            }
            safeCompactIndex = Math.max(retentionLimit, minMatchIndex);
        } else {
            safeCompactIndex = lastApplied;
        }

        long currentLogStart = raftLog.getStartIndex();
        boolean sizeThresholdReached = raftLog.getLogicalFileSize() > 512 * 1024 * 1024;
        
        long compactIndex = sizeThresholdReached
                ? safeCompactIndex
                : Math.min(safeCompactIndex, lastApplied - raftCompactThreshold);
        for (long pinned : snapshotPinIndex.values()) {
            compactIndex = Math.min(compactIndex, pinned);
        }
        final long finalCompactIndex = compactIndex;

        boolean compactionDue = finalCompactIndex > 0
                && ((finalCompactIndex - currentLogStart) >= raftCompactThreshold || sizeThresholdReached);

        if (compactionDue && isCompacting.compareAndSet(false, true)) {
            snapshotExecutor.execute(() -> {
                try {
                    // Make everything applied through finalCompactIndex durable and record that, so a crash can
                    // only ever need entries newer than the point the log is trimmed to.
                    flushDurableState(finalCompactIndex);
                    raftLog.compact(finalCompactIndex);
                    logger.debug("[{}] Chunked compaction complete: log now starts at {}",
                            nodeId, finalCompactIndex + 1);
                } catch (IOException e) {
                    logger.error("Failed to compact Raft log", e);
                } finally {
                    isCompacting.set(false);
                }
            });
        }
    }


    /**
     * Make offsets and message data applied through {@code index} durable and record the flush checkpoint.
     * {@code index} must be an index whose entry (and every earlier one) is completely applied.
     */
    private void flushDurableState(long index) throws IOException {
        if (messageStore == null) return;
        if (offsetManager != null) offsetManager.forceFlush();
        saveProducerSequences();
        messageStore.flushAndCheckpoint(index);
        if (index > checkpointedIndex) checkpointedIndex = index;
    }

    private final Object producerSequenceFileLock = new Object();
    private volatile long producerSequencesSavedVersion = -1;

    private Path producerSequencesFile() {
        return dataDir.resolve("producer-sequences.bin");
    }

    private void saveProducerSequences() throws IOException {
        synchronized (producerSequenceFileLock) {
            long version = producerSequences.version();
            if (version == producerSequencesSavedVersion) return;
            Path target = producerSequencesFile();
            Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
            try (var fos = new FileOutputStream(tmp.toFile())) {
                producerSequences.writeTo(fos);
                fos.getFD().sync();
            }
            Files.move(tmp, target, java.nio.file.StandardCopyOption.REPLACE_EXISTING, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            producerSequencesSavedVersion = version;
        }
    }

    private void loadProducerSequences() {
        Path file = producerSequencesFile();
        if (!Files.exists(file)) return;
        try (var in = new FileInputStream(file.toFile())) {
            producerSequences.readFrom(in);
            producerSequencesSavedVersion = producerSequences.version();
            logger.info("[{}] Restored {} producer sequence records", nodeId, producerSequences.size());
        } catch (IOException e) {
            logger.warn("[{}] Ignoring unreadable producer sequence file {}: {}", nodeId, file, e.toString());
        }
    }

    /** Called on the apply thread: at most once a second, checkpoint what has been applied so far. */
    private void maybeCheckpoint() {
        long index = appliedThrough;
        long now = System.currentTimeMillis();
        if (messageStore == null || index <= checkpointedIndex || now - lastCheckpointMs < CHECKPOINT_INTERVAL_MS) return;
        if (!checkpointInProgress.compareAndSet(false, true)) return;
        lastCheckpointMs = now;
        try {
            snapshotExecutor.execute(() -> {
                try {
                    flushDurableState(index);
                } catch (Exception e) {
                    logger.error("[{}] Failed to write flush checkpoint at {}", nodeId, index, e);
                } finally {
                    checkpointInProgress.set(false);
                }
            });
        } catch (RejectedExecutionException e) {
            checkpointInProgress.set(false);
        }
    }

    /**
     * Propose a new message to be replicated via Raft.
     * Routes through the aggregation queue for batch coalescing.
     */
    public CompletableFuture<Long> proposeAsync(String topic, byte[] payload, String key, long timestamp) {
        return proposeAsync(topic, com.google.protobuf.ByteString.copyFrom(payload), key, timestamp);
    }

    public CompletableFuture<Long> proposeAsync(String topic, com.google.protobuf.ByteString payload, String key, long timestamp) {
        return proposeAsync(topic, payload, key, timestamp, 0, 0);
    }

    public CompletableFuture<Long> proposeAsync(String topic, com.google.protobuf.ByteString payload, String key, long timestamp,
                                                long producerId, long sequence) {
        if (state != RaftState.LEADER) {
            CompletableFuture<Long> err = new CompletableFuture<>();
            err.completeExceptionally(new IOException("NOT_LEADER:" + (leaderId != null ? getLeaderAddress() : "UNKNOWN")));
            return err;
        }

        ProduceBatchRequest.BatchEntry.Builder batchEntry = ProduceBatchRequest.BatchEntry.newBuilder()
                .setPayload(payload)
                .setClientTimestamp(timestamp);
        if (key != null && !key.isEmpty()) {
            batchEntry.setKey(key);
        }
        if (producerId != 0) {
            batchEntry.setProducerId(producerId).setSequence(sequence);
        }

        CompletableFuture<Long> future = new CompletableFuture<>();
        ProposalRequest req = new ProposalRequest(topic, List.of(batchEntry.build()), future, producerId, sequence);

        if (!proposalQueue.offer(req)) {
            future.completeExceptionally(new IOException("Proposal queue full (" + proposalQueue.size()
                    + "/" + MAX_PENDING_PROPOSALS + "). Apply backpressure."));
            return future;
        }

        return future.orTimeout(PROPOSAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .exceptionally(e -> {
                    if (e instanceof java.util.concurrent.TimeoutException) {
                        throw new java.util.concurrent.CompletionException(
                                new IOException("Raft proposal timed out; entry may still commit"));
                    }
                    throw new java.util.concurrent.CompletionException(
                            new IOException("Raft proposal failed: " + e.getMessage(), e));
                });
    }

    public long propose(String topic, byte[] payload, String key, long timestamp) throws IOException {
        return propose(topic, com.google.protobuf.ByteString.copyFrom(payload), key, timestamp);
    }

    public long propose(String topic, com.google.protobuf.ByteString payload, String key, long timestamp) throws IOException {
        try {
            return proposeAsync(topic, payload, key, timestamp).join();
        } catch (java.util.concurrent.CompletionException e) {
            if (e.getCause() instanceof IOException) {
                throw (IOException) e.getCause();
            }
            throw new IOException(e.getCause());
        }
    }

    /**
     * Propose a batch of messages to be replicated via Raft as a single log entry.
     * The entire batch is serialized into one RaftEntry, replicated once, and applied atomically.
     * Blocks until the entry is committed (majority ACK) or times out.
     *
     * @param topic   The target topic
     * @param entries The batch entries from the ProduceBatchRequest
     * @return The base offset (offset of the first message in the batch)
     */
    public CompletableFuture<Long> proposeBatchAsync(String topic, List<ProduceBatchRequest.BatchEntry> entries) {
        return proposeBatchAsync(topic, entries, 0, 0);
    }

    public CompletableFuture<Long> proposeBatchAsync(String topic, List<ProduceBatchRequest.BatchEntry> entries,
                                                     long producerId, long firstSequence) {
        if (producerId != 0) {
            List<ProduceBatchRequest.BatchEntry> stamped = new ArrayList<>(entries.size());
            for (int i = 0; i < entries.size(); i++) {
                stamped.add(entries.get(i).toBuilder().setProducerId(producerId).setSequence(firstSequence + i).build());
            }
            entries = stamped;
        }
        if (state != RaftState.LEADER) {
            CompletableFuture<Long> err = new CompletableFuture<>();
            err.completeExceptionally(new IOException("NOT_LEADER:" + (leaderId != null ? getLeaderAddress() : "UNKNOWN")));
            return err;
        }

        CompletableFuture<Long> future = new CompletableFuture<>();
        ProposalRequest req = new ProposalRequest(topic, entries, future, producerId, firstSequence);

        if (!proposalQueue.offer(req)) {
            future.completeExceptionally(new IOException("Proposal queue full (" + proposalQueue.size()
                    + "/" + MAX_PENDING_PROPOSALS + "). Apply backpressure."));
            return future;
        }

        return future.orTimeout(PROPOSAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .exceptionally(e -> {
                    if (e instanceof java.util.concurrent.TimeoutException) {
                        throw new java.util.concurrent.CompletionException(
                                new IOException("Raft batch proposal timed out; entry may still commit"));
                    }
                    throw new java.util.concurrent.CompletionException(
                            new IOException("Raft batch proposal failed: " + e.getMessage(), e));
                });
    }

    public long proposeBatch(String topic, List<ProduceBatchRequest.BatchEntry> entries) throws IOException {
        try {
            return proposeBatchAsync(topic, entries).join();
        } catch (java.util.concurrent.CompletionException e) {
            if (e.getCause() instanceof IOException) {
                throw (IOException) e.getCause();
            }
            throw new IOException(e.getCause());
        }
    }

    /**
     * Propose a cross-topic atomic batch to be replicated via Raft.
     * All topic writes are applied atomically in applyCommitted().
     *
     * @param slices  list of (topic, entries) pairs — must contain ≥2 topics
     * @return map of topic -> base offset, populated after commit
     */
    public CompletableFuture<Map<String, Long>> proposeAtomicBatchAsync(List<AtomicBatchTopicSlice> slices) {
        return proposeAtomicBatchAsync(slices, 0, 0);
    }

    public CompletableFuture<Map<String, Long>> proposeAtomicBatchAsync(List<AtomicBatchTopicSlice> slices, long producerId, long sequence) {
        if (producerId != 0) {
            List<AtomicBatchTopicSlice> stamped = new ArrayList<>(slices.size());
            for (AtomicBatchTopicSlice sl : slices) {
                var b = sl.toBuilder();
                if (b.getEntriesCount() > 0) {
                    b.setEntries(0, b.getEntries(0).toBuilder().setProducerId(producerId).setSequence(sequence));
                }
                stamped.add(b.build());
            }
            slices = stamped;
        }
        if (slices.size() < 2) {
            CompletableFuture<Map<String, Long>> err = new CompletableFuture<>();
            err.completeExceptionally(new IllegalArgumentException("ATOMIC_BATCH requires at least 2 topics. Use proposeBatch() for single-topic."));
            return err;
        }

        if (state != RaftState.LEADER) {
            CompletableFuture<Map<String, Long>> err = new CompletableFuture<>();
            err.completeExceptionally(new IOException("NOT_LEADER:" +
                (leaderId != null ? getLeaderAddress() : "UNKNOWN")));
            return err;
        }

        CompletableFuture<Map<String, Long>> future = new CompletableFuture<>();
        AtomicProposalRequest req = new AtomicProposalRequest(slices, future, producerId, sequence);

        if (!atomicProposalQueue.offer(req)) {
            future.completeExceptionally(new IOException("Atomic proposal queue full (" + atomicProposalQueue.size()
                    + "/" + MAX_PENDING_PROPOSALS + "). Apply backpressure."));
            return future;
        }

        return future.orTimeout(PROPOSAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .exceptionally(e -> {
                    if (e instanceof java.util.concurrent.TimeoutException) {
                        throw new java.util.concurrent.CompletionException(new IOException("Atomic batch proposal timed out; entry may still commit"));
                    }
                    throw new java.util.concurrent.CompletionException(
                            new IOException("Atomic batch proposal failed: " + e.getMessage(), e));
                });
    }

    public Map<String, Long> proposeAtomicBatch(List<AtomicBatchTopicSlice> slices) throws IOException {
        try {
            return proposeAtomicBatchAsync(slices).join();
        } catch (java.util.concurrent.CompletionException e) {
            if (e.getCause() instanceof IOException) {
                throw (IOException) e.getCause();
            }
            if (e.getCause() instanceof RuntimeException) {
                throw (RuntimeException) e.getCause();
            }
            throw new IOException(e.getCause());
        }
    }
    /**
     * Propose a consumer offset commit to be replicated via Raft.
     * Ensures offset durability across leader failover.
     *
     * @param consumerGroup the consumer group
     * @param topic         the topic
     * @param offset        the next offset to read (last processed + 1)
     * @return the committed Raft log index
     * @throws IOException if not leader, or commitment fails
     */
    public CompletableFuture<Long> proposeOffsetCommitAsync(String consumerGroup, String topic, long offset) {
        return proposeControlEntry("offset commit", b -> b
                .setTopic(topic)
                .setCommandType(RaftCommandType.OFFSET_COMMIT)
                .setConsumerGroup(consumerGroup)
                .setOffsetValue(offset));
    }

    public CompletableFuture<Long> proposeDeliveryCountAsync(String consumerGroup, String topic, long offset, int count) {
        return proposeControlEntry("delivery count", b -> b
                .setTopic(topic)
                .setCommandType(RaftCommandType.DELIVERY_COUNT)
                .setConsumerGroup(consumerGroup)
                .setOffsetValue(offset)
                .setDeliveryCount(count));
    }

    private CompletableFuture<Long> proposeControlEntry(String what, java.util.function.UnaryOperator<RaftEntry.Builder> shape) {
        lock.lock();
        long index = -1;
        long proposalTerm;
        CompletableFuture<Long> future;
        try {
            if (state != RaftState.LEADER) {
                CompletableFuture<Long> err = new CompletableFuture<>();
                err.completeExceptionally(new IOException("NOT_LEADER:" + (leaderId != null ? getLeaderAddress() : "UNKNOWN")));
                return err;
            }

            proposalTerm = currentTerm;
            index = uncommittedNextIndex++;

            if (pendingProposals.size() >= MAX_PENDING_PROPOSALS) {
                uncommittedNextIndex--;
                CompletableFuture<Long> err = new CompletableFuture<>();
                err.completeExceptionally(new IOException("Too many pending proposals (" + pendingProposals.size()
                        + "/" + MAX_PENDING_PROPOSALS + ")"));
                return err;
            }

            RaftEntry entry = shape.apply(RaftEntry.newBuilder()
                    .setTerm(proposalTerm)
                    .setIndex(index))
                    .build();

            future = new CompletableFuture<>();
            pendingProposals.put(index, new ProposalState(proposalTerm, future));

            long finalProposalTerm = proposalTerm;
            enqueueAppend(() -> appendLeaderEntries(finalProposalTerm,
                    java.util.Collections.singletonList(entry)));

        } catch (Throwable t) {
            if (index != -1) {
                pendingProposals.remove(index);
                if (uncommittedNextIndex == index + 1) {
                    uncommittedNextIndex = index;
                }
            }
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            CompletableFuture<Long> err = new CompletableFuture<>();
            err.completeExceptionally(t);
            return err;
        } finally {
            lock.unlock();
        }

        final long finalIndex = index;
        return future.orTimeout(PROPOSAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .exceptionally(e -> {
                    if (e instanceof TimeoutException) {
                        ProposalState ps = pendingProposals.get(finalIndex);
                        if (ps != null) {
                            ps.timedOut = true;
                            if (pendingProposals.size() > MAX_PENDING_PROPOSALS / 2) {
                                logger.warn("[{}] High number of pending proposals: {} (threshold: {})",
                                        nodeId, pendingProposals.size(), MAX_PENDING_PROPOSALS);
                            }
                        }
                        throw new CompletionException(new IOException("Raft " + what + " timed out (index=" + finalIndex + "); entry may still commit"));
                    }
                    throw new CompletionException(new IOException("Raft " + what + " failed: " + e.getMessage(), e));
                });
    }

    public long proposeOffsetCommit(String consumerGroup, String topic, long offset) throws IOException {
        try {
            return proposeOffsetCommitAsync(consumerGroup, topic, offset).join();
        } catch (java.util.concurrent.CompletionException e) {
            if (e.getCause() instanceof IOException) {
                throw (IOException) e.getCause();
            }
            throw new IOException(e.getCause());
        }
    }


    private boolean isKnownPeer(String id) {
        if (id == null) return false;
        for (PeerAddress p : peers) {
            if (p.id().equals(id)) return true;
        }
        return false;
    }

    /**
     * Handle an incoming RequestVote RPC from a candidate.
     */
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        if (!isKnownPeer(request.getCandidateId())) {
            logger.warn("[{}] Ignoring RequestVote from '{}': not a configured peer", nodeId, request.getCandidateId());
            return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
        }
        boolean voteGranted = false;
        long term;

        lock.lock();
        try {
            if (request.getTerm() > currentTerm) {
                stepDown(request.getTerm());
            }

            if (request.getTerm() >= currentTerm) {
                boolean canVote = (votedFor == null || votedFor.equals(request.getCandidateId()));
                boolean logOk = isLogUpToDate(request.getLastLogIndex(), request.getLastLogTerm());

                if (canVote && logOk) {
                    votedFor = request.getCandidateId();
                    resetElectionTimer();
                    voteGranted = true;
                }
            }
            term = currentTerm;
        } finally {
            lock.unlock();
        }

        if (voteGranted || stateSaveNeeded) {
            boolean saved = savePersistentState();
            if (voteGranted && !saved) {
                voteGranted = false;
                logger.error("[{}] Refusing the vote for {} in term {}: it could not be written to disk",
                        nodeId, request.getCandidateId(), request.getTerm());
            } else if (voteGranted) {
                logger.info("[{}] Granted vote to {} for term {}", nodeId, request.getCandidateId(), request.getTerm());
            }
        }

        return RequestVoteResponse.newBuilder()
                .setTerm(term)
                .setVoteGranted(voteGranted)
                .build();
    }

    /**
     * Handle an incoming PreVote RPC from a candidate.
     */
    public PreVoteResponse handlePreVote(PreVoteRequest request) {
        if (!isKnownPeer(request.getCandidateId())) {
            logger.warn("[{}] Ignoring PreVote from '{}': not a configured peer", nodeId, request.getCandidateId());
            return PreVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
        }
        lock.lock();
        try {
            if (request.getTerm() <= currentTerm) {
                return PreVoteResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setVoteGranted(false)
                        .build();
            }

            boolean leaderAlive = (state == RaftState.LEADER)
                    || (lastHeartbeatReceivedMs > 0
                        && (System.currentTimeMillis() - lastHeartbeatReceivedMs) < ELECTION_TIMEOUT_MAX_MS);

            if (leaderAlive) {
                logger.info("[{}] Rejecting pre-vote for {} (term {}) — leader is alive (state={})",
                        nodeId, request.getCandidateId(), request.getTerm(), state);
                return PreVoteResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setVoteGranted(false)
                        .build();
            }

            boolean logOk = isLogUpToDate(request.getLastLogIndex(), request.getLastLogTerm());

            if (logOk) {
                logger.info("[{}] Granted pre-vote to {} for proposed term {}",
                        nodeId, request.getCandidateId(), request.getTerm());
            }

            return PreVoteResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setVoteGranted(logOk)
                    .build();

        } finally {
            lock.unlock();
        }
    }

    /**
     * Handle an incoming AppendEntries RPC from the leader.
     * Also serves as heartbeat when entries list is empty.
     */
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        if (!isKnownPeer(request.getLeaderId())) {
            logger.warn("[{}] Ignoring AppendEntries from '{}': not a configured peer", nodeId, request.getLeaderId());
            return rejectAppendEntries();
        }
        boolean[] logNeedsSync = new boolean[1];
        AppendEntriesResponse response = handleAppendEntriesLocked(request, logNeedsSync);
        persistStateIfDirty();
        if (logNeedsSync[0]) {
            try {
                raftLog.sync();
            } catch (IOException e) {
                logger.error("[{}] Failed to sync the raft log; rejecting AppendEntries", nodeId, e);
                return AppendEntriesResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setSuccess(false)
                        .setMatchIndex(raftLog.getLastIndex())
                        .build();
            }
        }
        return response;
    }

    private AppendEntriesResponse handleAppendEntriesLocked(AppendEntriesRequest request, boolean[] logNeedsSync) {
        lock.lock();
        try {
            if (request.getTerm() > currentTerm) {
                stepDown(request.getTerm());
            }

            if (request.getTerm() < currentTerm) {
                return rejectAppendEntries();
            }

            state = RaftState.FOLLOWER;
            leaderId = request.getLeaderId();
            lastHeartbeatReceivedMs = System.currentTimeMillis();
            resetElectionTimer();

            if (snapshotInstalling) {
                // The log and state machine are being replaced; the leader retries afterwards.
                return rejectAppendEntries();
            }

            if (request.getPrevLogIndex() > 0) {
                long prevTerm = raftLog.getTermAt(request.getPrevLogIndex());
                if (request.getPrevLogIndex() > raftLog.getLastIndex() || 
                   (prevTerm != 0 && prevTerm != request.getPrevLogTerm())) {
                    return rejectAppendEntries();
                }
            }

            if (!request.getEntriesList().isEmpty()) {
                AppendEntriesResponse rejection = reconcileAndAppendEntries(request.getEntriesList(), logNeedsSync);
                if (rejection != null) return rejection;
            }

            if (request.getLeaderCommit() > commitIndex) {
                long indexOfLastNewEntry = request.getPrevLogIndex() + request.getEntriesCount();
                // Never move commitIndex backwards: a delayed or reordered RPC can carry a small
                // prevLogIndex + entriesCount while leaderCommit is still ahead of our commitIndex.
                long newCommit = Math.min(request.getLeaderCommit(), indexOfLastNewEntry);
                if (newCommit > commitIndex) {
                    commitIndex = newCommit;
                    applyCommitted();
                }
            }

            long matchIdx = request.getPrevLogIndex() + request.getEntriesCount();
            return AppendEntriesResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setSuccess(true)
                    .setMatchIndex(matchIdx)
                    .build();

        } finally {
            lock.unlock();
        }
    }

    private AppendEntriesResponse rejectAppendEntries() {
        return AppendEntriesResponse.newBuilder()
                .setTerm(currentTerm)
                .setSuccess(false)
                .setMatchIndex(raftLog.getLastIndex())
                .build();
    }

    /**
     * Reconcile incoming entries with the local log (handle conflicts, gaps) and append new ones.
     * Returns a rejection response if an error occurs, or null on success.
     */
    private AppendEntriesResponse reconcileAndAppendEntries(List<RaftEntry> entries, boolean[] logNeedsSync) {
        List<RaftEntry> newEntries = new ArrayList<>();
        for (RaftEntry entry : entries) {
            long existingTerm = raftLog.getTermAt(entry.getIndex());
            if (existingTerm != 0 && existingTerm != entry.getTerm()) {
                try {
                    raftLog.truncateFromWithoutSync(entry.getIndex());
                    logNeedsSync[0] = true;
                } catch (IOException e) {
                    logger.error("[{}] Failed to truncate raft log at {}", nodeId, entry.getIndex(), e);
                    return rejectAppendEntries();
                }
            }

            long expectedIndex = raftLog.getLastIndex() + newEntries.size() + 1;
            if (entry.getIndex() == expectedIndex) {
                newEntries.add(entry);
            } else if (entry.getIndex() > expectedIndex) {
                logger.error("[{}] Detected gap in AppendEntries: expected {}, got {}", nodeId, expectedIndex, entry.getIndex());
                return rejectAppendEntries();
            }
        }

        if (!newEntries.isEmpty()) {
            try {
                raftLog.appendWithoutSync(newEntries);
                logNeedsSync[0] = true;
            } catch (IOException e) {
                logger.error("[{}] Failed to append batch of {} raft entries", nodeId, newEntries.size(), e);
                return rejectAppendEntries();
            }
        }
        return null;
    }

    /**
     * Handle an incoming Tier 2 Incremental Sync chunk.
     */
    public IncrementalSnapshotChunkResponse handleIncrementalSnapshotChunk(IncrementalSnapshotChunk request) {
        if (!isKnownPeer(request.getLeaderId())) {
            logger.warn("[{}] Ignoring snapshot chunk from '{}': not a configured peer", nodeId, request.getLeaderId());
            return IncrementalSnapshotChunkResponse.newBuilder().setTerm(currentTerm).setSuccess(false).build();
        }
        IncrementalSnapshotChunkResponse response = handleIncrementalSnapshotChunkLocked(request);
        persistStateIfDirty();
        return response;
    }

    private IncrementalSnapshotChunkResponse handleIncrementalSnapshotChunkLocked(IncrementalSnapshotChunk request) {
        long termToReturn;
        lock.lock();
        try {
            if (request.getTerm() > currentTerm) {
                stepDown(request.getTerm());
            }

            if (request.getTerm() < currentTerm) {
                return IncrementalSnapshotChunkResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setSuccess(false)
                        .build();
            }

            resetElectionTimer();
            leaderId = request.getLeaderId();
            state = RaftState.FOLLOWER;
            termToReturn = currentTerm;
        } finally {
            lock.unlock();
        }

        try {
            String topic = request.getTopic();
            String fileName = request.getFileName();
            Path tempSnapshotDir = dataDir.resolve(".snapshot-tmp");
            Path filePath;
            try {
                filePath = resolveSnapshotFile(tempSnapshotDir, topic, fileName);
            } catch (IllegalArgumentException e) {
                logger.warn("[{}] Rejecting snapshot chunk from {}: {}", nodeId, request.getLeaderId(), e.getMessage());
                return IncrementalSnapshotChunkResponse.newBuilder()
                        .setTerm(termToReturn)
                        .setSuccess(false)
                        .build();
            }
            Files.createDirectories(filePath.getParent());
            
            if (request.getFileOffset() == 0) {
                 logger.info("[{}] Receiving Tier 2 Sync chunk for topic: {}, file: {}", nodeId, topic, fileName);
            }

            try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(filePath, 
                    java.nio.file.StandardOpenOption.CREATE, 
                    java.nio.file.StandardOpenOption.READ, 
                    java.nio.file.StandardOpenOption.WRITE)) {
                
                if (request.getFileOffset() == 0) {
                    // A new transfer of this file: drop anything an earlier, abandoned attempt left behind.
                    channel.truncate(0);
                }
                int size = request.getData().size();
                if (size > 0) {
                    java.nio.MappedByteBuffer mappedBuffer = channel.map(java.nio.channels.FileChannel.MapMode.READ_WRITE, request.getFileOffset(), size);
                    request.getData().copyTo(mappedBuffer);
                    mappedBuffer.force(); 
                }
            }

            return IncrementalSnapshotChunkResponse.newBuilder()
                    .setTerm(termToReturn)
                    .setSuccess(true)
                    .build();
        } catch (Exception e) {
            logger.error("Error handling IncrementalSnapshotChunk", e);
            return IncrementalSnapshotChunkResponse.newBuilder()
                    .setTerm(termToReturn)
                    .setSuccess(false)
                    .build();
        }
    }

    /**
     * Resolve where a snapshot chunk is staged, refusing names that could escape the staging
     * directory. Topic and file name arrive over the network and must each be a single plain path
     * component: no separators, no "." / "..", no NUL.
     */
    static Path resolveSnapshotFile(Path stagingDir, String topic, String fileName) {
        requirePlainName(topic, "topic");
        requirePlainName(fileName, "file name");
        Path base = stagingDir.toAbsolutePath().normalize();
        Path resolved = base.resolve(topic).resolve(fileName).normalize();
        if (!resolved.startsWith(base) || resolved.getNameCount() != base.getNameCount() + 2) {
            throw new IllegalArgumentException("snapshot path escapes staging directory");
        }
        return resolved;
    }

    private static void requirePlainName(String name, String what) {
        if (name == null || name.isEmpty() || name.equals(".") || name.equals("..")
                || name.indexOf('/') >= 0 || name.indexOf('\\') >= 0 || name.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("illegal snapshot " + what + ": '" + name + "'");
        }
    }

    /**
     * Handle the completion of a Tier 2 Incremental Sync.
     */
    public IncrementalSnapshotDoneResponse handleIncrementalSnapshotDone(IncrementalSnapshotDoneRequest request) {
        if (!isKnownPeer(request.getLeaderId())) {
            logger.warn("[{}] Ignoring snapshot completion from '{}': not a configured peer", nodeId, request.getLeaderId());
            return IncrementalSnapshotDoneResponse.newBuilder().setTerm(currentTerm).setSuccess(false).build();
        }
        IncrementalSnapshotDoneResponse response = handleIncrementalSnapshotDoneLocked(request);
        persistStateIfDirty();
        return response;
    }

    private IncrementalSnapshotDoneResponse handleIncrementalSnapshotDoneLocked(IncrementalSnapshotDoneRequest request) {
        lock.lock();
        try {
            if (request.getTerm() > currentTerm) {
                stepDown(request.getTerm());
            }

            if (request.getTerm() < currentTerm) {
                return IncrementalSnapshotDoneResponse.newBuilder()
                        .setTerm(currentTerm)
                        .setSuccess(false)
                        .build();
            }

            resetElectionTimer();
            leaderId = request.getLeaderId();
            state = RaftState.FOLLOWER;

            long snapshotIndex = request.getLastIncludedIndex();
            if (snapshotIndex > lastApplied) {
                applySnapshotState(request, snapshotIndex);
            } else {
                // Nothing to install: what was staged is older than what we have, and must not be activated later.
                SnapshotManager.discardStaged(dataDir);
            }

            return IncrementalSnapshotDoneResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setSuccess(true)
                    .build();
        } catch (Exception e) {
            logger.error("Error handling IncrementalSnapshotDone", e);
            return IncrementalSnapshotDoneResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setSuccess(false)
                    .build();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Apply a Tier 2 snapshot. Must be called with {@link #lock} held (it is released while we wait).
     *
     * The state swap (moving segment files into place, reloading the store, replacing offset-manager
     * state, resetting lastApplied) runs as a task ON the single-threaded apply executor. That gives
     * mutual exclusion with entry application without another lock: no entry is applied while the
     * store is being replaced, and lastApplied is only ever written by the apply thread, so it can't
     * be moved backwards by a racing apply pass. Meanwhile {@link #snapshotInstalling} makes
     * AppendEntries reject, so the log can't change under the install.
     */
    private void applySnapshotState(IncrementalSnapshotDoneRequest request, long snapshotIndex) throws IOException {
        logger.info("[{}] Received IncrementalSnapshotDone. Advancing state up to index {}", nodeId, snapshotIndex);

        CompletableFuture<Void> done = new CompletableFuture<>();
        snapshotInstalling = true;
        try {
            try {
                applyExecutor.execute(() -> {
                    try {
                        installSnapshotOnApplyThread(request, snapshotIndex);
                        done.complete(null);
                    } catch (Throwable t) {
                        done.completeExceptionally(t);
                    }
                });
            } catch (RejectedExecutionException e) {
                throw new IOException("Apply executor is shut down; cannot install snapshot", e);
            }

            lock.unlock(); // the install task takes the lock itself; never wait for it while holding it
            try {
                done.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while installing snapshot", e);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof IOException) {
                    logger.error("FATAL: Failed to apply Tier 2 Sync. Panicking!", cause);
                    if (System.getProperty("drmq.test.mode") != null) {
                        running = false;
                        throw new IllegalStateException("Failed to apply Tier 2 Sync", cause);
                    } else {
                        System.exit(1);
                    }
                }
                throw new IOException("Failed to install snapshot", cause);
            } finally {
                lock.lock();
            }
        } finally {
            snapshotInstalling = false;
        }
    }

    /** Runs on the apply thread. See {@link #applySnapshotState}. */
    private void installSnapshotOnApplyThread(IncrementalSnapshotDoneRequest request, long snapshotIndex)
            throws IOException {
        if (snapshotIndex <= lastApplied) {
            // Entries up to (or past) the snapshot were applied while this task was queued.
            // Activating the staged files now would overwrite newer data with older.
            logger.info("[{}] Skipping Tier 2 sync: already applied up to {} (snapshot {})",
                    nodeId, lastApplied, snapshotIndex);
            // What was staged is older than what we have; left in place it would be activated on restart.
            SnapshotManager.discardStaged(dataDir);
            return;
        }

        SnapshotManager.prepareActivation(dataDir, request.getFileManifestMap());
        SnapshotManager.activateSnapshot(dataDir);

        if (request.getFileManifestCount() > 0) {
            messageStore.reconcileWithManifest(request.getFileManifestMap());
        }
        messageStore.reload();
        if (offsetManager != null) {
            offsetManager.applySnapshot(request.getOffsetManagerStateMap());
        }
        if (!request.getProducerSequences().isEmpty()) {
            producerSequences.readFrom(request.getProducerSequences().newInput());
            replaceDeliveryCounts(request.getDeliveryCountsList());
        }
        // The installed files are newer than any checkpoint: record that they are durable through the
        // snapshot, or a crash would roll the checkpoint back over data the Raft log no longer holds.
        flushDurableState(snapshotIndex);
        appliedThrough = snapshotIndex;

        lock.lock();
        try {
            // Drops entries covered by the snapshot and remembers the boundary's term so
            // vote/consistency checks keep working with an empty log.
            raftLog.installSnapshotBoundary(snapshotIndex, request.getLastIncludedTerm());
            lastApplied = snapshotIndex;
            lastAppliedTerm = request.getLastIncludedTerm();
            commitIndex = Math.max(commitIndex, snapshotIndex);
            stateSaveNeeded = true;
            logger.info("[{}] Successfully applied Tier 2 sync. lastApplied={}, commitIndex={}",
                    nodeId, snapshotIndex, commitIndex);
        } finally {
            lock.unlock();
        }
    }

    /**
     Election restriction: only vote for candidates whose log
     * is at least as up-to-date as ours.
     */
    private boolean isLogUpToDate(long candidateLastIndex, long candidateLastTerm) {
        long myLastTerm = raftLog.getLastTerm();
        long myLastIndex = raftLog.getLastIndex();

        if (candidateLastTerm != myLastTerm) {
            return candidateLastTerm > myLastTerm;
        }
        return candidateLastIndex >= myLastIndex;
    }


    private boolean savePersistentState() {
        long term;
        String voted;
        long applied;
        long appliedTerm;
        long seq;
        
        lock.lock();
        try {
            term = currentTerm;
            voted = votedFor;
            applied = lastApplied;
            appliedTerm = lastAppliedTerm;
            stateSaveNeeded = false;
            seq = ++stateSaveSeq;
        } finally {
            lock.unlock();
        }

        // Writers snapshot state under `lock` but perform I/O outside it. Serialize the
        // I/O and drop a snapshot that was overtaken by a newer one, otherwise a stale
        // (term, votedFor) pair could replace a newer one on disk and allow a double vote
        // after a crash.
        synchronized (stateFileLock) {
        if (seq < lastPersistedSeq) {
            return true;
        }
        Path tempPath = null;
        try {
            Properties props = new Properties();
            props.setProperty("currentTerm", String.valueOf(term));
            props.setProperty("votedFor", voted != null ? voted : "");
            props.setProperty("lastApplied", String.valueOf(applied));
            props.setProperty("lastAppliedTerm", String.valueOf(appliedTerm));
            tempPath = Files.createTempFile(stateFilePath.getParent(), stateFilePath.getFileName().toString(), ".tmp");
            try (FileOutputStream fos = new FileOutputStream(tempPath.toFile())) {
                props.store(fos, "Raft persistent state");
                fos.getFD().sync();  
            }

            try {
                Files.move(tempPath, stateFilePath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException e) {
                Files.move(tempPath, stateFilePath, StandardCopyOption.REPLACE_EXISTING);
            }

            Path parentDir = stateFilePath.getParent();
            if (parentDir != null) {
                try (FileChannel dirChannel = FileChannel.open(parentDir, StandardOpenOption.READ)) {
                    dirChannel.force(true);
                }
            }
            lastPersistedSeq = seq;
        } catch (IOException e) {
            logger.error("[{}] Failed to save persistent state", nodeId, e);
            stateSaveNeeded = true;
            return false;
        } finally {
            if (tempPath != null) {
                try {
                    Files.deleteIfExists(tempPath);
                } catch (IOException ignored) {
                }
            }
        }
        return true;
        }
    }

    private void persistStateIfDirty() {
        if (stateSaveNeeded) {
            savePersistentState();
        }
    }

    private void loadPersistentState() throws IOException {
        loadProducerSequences();
        if (!Files.exists(stateFilePath)) {
            currentTerm = 0;
            votedFor = null;
            lastApplied = 0;
            commitIndex = Math.min(raftLog.getLastIndex(), Math.max(commitIndex, lastApplied));
            uncommittedNextIndex = raftLog.getLastIndex() + 1;
            return;
        }

        try {
            Properties props = new Properties();
            try (InputStream in = new FileInputStream(stateFilePath.toFile())) {
                props.load(in);
            }
            currentTerm = Long.parseLong(props.getProperty("currentTerm", "0"));
            String vf = props.getProperty("votedFor", "");
            votedFor = vf.isEmpty() ? null : vf;
            lastApplied = Long.parseLong(props.getProperty("lastApplied", "0"));
            lastAppliedTerm = Long.parseLong(props.getProperty("lastAppliedTerm", "0"));
            
            long checkpoint = messageStore != null ? messageStore.getFlushCheckpoint() : -1;
            long msRaftIndex = messageStore != null ? messageStore.getLastAppliedRaftIndex() : -1;
            if (checkpoint >= 0) {
                // MessageStore recovery already discarded everything past the checkpoint, and the Raft log is
                // never compacted beyond it, so resume exactly there and replay the rest.
                if (lastApplied != checkpoint) {
                    logger.info("[{}] Resuming from flush checkpoint {} (state file said {})", nodeId, checkpoint, lastApplied);
                }
                lastApplied = checkpoint;
                lastAppliedTerm = raftLog.getTermAt(lastApplied);
                if (lastAppliedTerm == 0) {
                    lastAppliedTerm = Long.parseLong(props.getProperty("lastAppliedTerm", "0"));
                }
                checkpointedIndex = checkpoint;
            } else if (msRaftIndex >= 0 && msRaftIndex != lastApplied) {
                logger.info("[{}] Aligning lastApplied from {} to MessageStore's {} for mathematically idempotent recovery", nodeId, lastApplied, msRaftIndex);
                lastApplied = msRaftIndex;
                lastAppliedTerm = raftLog.getTermAt(lastApplied);
                if (lastAppliedTerm == 0) {
                    lastAppliedTerm = Long.parseLong(props.getProperty("lastAppliedTerm", "0"));
                }
            }
            
            if (raftLog.getLastIndex() == 0 && lastApplied > 0 && raftLog.getStartIndex() != lastApplied + 1) {
                raftLog.installSnapshotBoundary(lastApplied, lastAppliedTerm);
            }
            commitIndex = Math.min(raftLog.getLastIndex(), Math.max(commitIndex, lastApplied));
            if (raftLog.getLastIndex() - raftLog.getStartIndex() > raftCompactThreshold) {
                long compactUpTo = lastApplied - 100;
                if (compactUpTo > raftLog.getStartIndex()) {
                    raftLog.compact(compactUpTo);
                    logger.info("[{}] Compacted Raft log on startup up to index {}", nodeId, compactUpTo);
                }
            }
            
            appliedThrough = lastApplied;
            uncommittedNextIndex = raftLog.getLastIndex() + 1;
            logger.info("[{}] Loaded persistent state: term={}, votedFor={}, lastApplied={}, uncommittedNextIndex={}",
                    nodeId, currentTerm, votedFor, lastApplied, uncommittedNextIndex);
        } catch (IOException | NumberFormatException e) {
            throw new IOException("Failed to load persistent state", e);
        }
    }

   

    public RaftState getState() { return state; }
    public long getCurrentTerm() { return currentTerm; }
    public String getNodeId() { return nodeId; }
    public String getLeaderId() { return leaderId; }
    public long getCommitIndex() { return commitIndex; }
    public long getLastApplied() { return lastApplied; }
    public boolean isLeader() { return state == RaftState.LEADER; }
    public long getLastLogIndex() { return raftLog.getLastIndex(); }
    /**
     * Milliseconds since this leader last got an answer from the peer (any RPC reply, including heartbeats), or
     * {@code -1} if this node is not the leader and so has no view of its peers.
     */
    public long getPeerContactAgeMs(String peerId) {
        if (state != RaftState.LEADER) return -1;
        Long last = lastContactTime.get(peerId);
        return last == null ? Long.MAX_VALUE : Math.max(0, System.currentTimeMillis() - last);
    }

    public Map<String, Long> getMatchIndexMap() { return Collections.unmodifiableMap(matchIndex); }
    public List<String> getPeerIds() { return peers.stream().map(PeerAddress::id).toList(); }
    public String getHost() { return host; }

    public PeerAddress getPeerAddress(String peerId) {
        if (peerId == null) return null;
        for (PeerAddress peer : peers) {
            if (peer.id().equals(peerId)) {
                return peer;
            }
        }
        return null;
    }

    /**
     * Get the leader's address as "host:port" for client redirection.
     */
    public String getLeaderAddress() {
        if (leaderId == null) return null;
        if (leaderId.equals(nodeId)) return (host != null && !host.isBlank() ? host : "localhost") + ":" + port;
        for (PeerAddress peer : peers) {
            if (peer.id().equals(leaderId)) {
                return peer.address();
            }
        }
        return null;
    }

    private long recordElectionDuration(boolean won) {
        if (electionStartNanos <= 0) {
            return 0;
        }
        long durationNanos = System.nanoTime() - electionStartNanos;
        electionStartNanos = 0;
        BrokerMetrics.get().recordRaftElection(won, durationNanos);
        return TimeUnit.NANOSECONDS.toMillis(durationNanos);
    }
}
