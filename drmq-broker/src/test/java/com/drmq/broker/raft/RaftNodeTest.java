package com.drmq.broker.raft;

import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.BrokerConfig;
import com.drmq.broker.MessageStore;
import com.drmq.broker.OffsetManager;
import com.drmq.broker.persistence.LogManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import com.drmq.protocol.*;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for RaftNode — covers core Raft consensus, Pre-Vote (§9.6),
 * election mechanics, and edge cases around leader disruption prevention.
 */
class RaftNodeTest {

    @TempDir
    Path tempDir;

    private LogManager logManager;
    private MessageStore messageStore;
    private OffsetManager offsetManager;
    private RaftNode raftNode;

    private final String nodeId = "node1";
    private final PeerAddress peer2 = new PeerAddress("node2", "localhost", 9093);
    private final PeerAddress peer3 = new PeerAddress("node3", "localhost", 9094);

    @BeforeEach
    void setUp() throws IOException {
        logManager = new LogManager(tempDir.toString());
        messageStore = new MessageStore(logManager, new BrokerConfig(9092, tempDir.toString()));
        offsetManager = new OffsetManager(tempDir.toString());
        raftNode = new RaftNode(nodeId, 9092, List.of(peer2, peer3), messageStore, offsetManager, tempDir);
    }

    @AfterEach
    void tearDown() throws IOException {
        if (raftNode != null) raftNode.stop();
        if (logManager != null) logManager.close();
    }

    /** Register all RPC handlers (pre-vote, vote, append) with configurable responses. */
    private void registerAllHandlers(boolean grantPreVote, boolean grantVote, boolean appendSuccess) {
        for (String peerId : List.of("node2", "node3")) {
            raftNode.registerPreVoteHandler(peerId, req ->
                PreVoteResponse.newBuilder().setTerm(req.getTerm() - 1).setVoteGranted(grantPreVote).build()
            );
            raftNode.registerVoteHandler(peerId, req ->
                RequestVoteResponse.newBuilder().setTerm(req.getTerm()).setVoteGranted(grantVote).build()
            );
            raftNode.registerAppendHandler(peerId, req ->
                AppendEntriesResponse.newBuilder().setTerm(req.getTerm()).setSuccess(appendSuccess).setMatchIndex(0).build()
            );
        }
    }

    // ===========================
    //  Basic State Tests
    // ===========================

    @Test
    void initialStateIsFollower() {
        assertEquals(RaftState.FOLLOWER, raftNode.getState());
        assertEquals(0, raftNode.getCurrentTerm());
        assertEquals(nodeId, raftNode.getNodeId());
        assertNull(raftNode.getLeaderId());
    }

    // ===========================
    //  AppendEntries Tests
    // ===========================

    @Test
    void handlesAppendEntriesFromValidLeader() {
        AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                .setTerm(1).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0)
                .build();

        AppendEntriesResponse response = raftNode.handleAppendEntries(request);

        assertTrue(response.getSuccess());
        assertEquals(1, response.getTerm());
        assertEquals(1, raftNode.getCurrentTerm());
        assertEquals("node2", raftNode.getLeaderId());
        assertEquals(RaftState.FOLLOWER, raftNode.getState());
    }

    @Test
    void rejectsAppendEntriesFromOlderTerm() {
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(2).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build());

        AppendEntriesResponse response = raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(1).setLeaderId("node3").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build());

        assertFalse(response.getSuccess());
        assertEquals(2, response.getTerm());
        assertEquals("node2", raftNode.getLeaderId());
    }

    // ===========================
    //  Incremental Sync Tests
    // ===========================

    @Test
    void handlesIncrementalSnapshotChunkFromValidLeader() {
        // Assume node has some initial state
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(1).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build());

        // Send a chunk
        IncrementalSnapshotChunk chunk = IncrementalSnapshotChunk.newBuilder()
                .setTerm(2)
                .setLeaderId("node3")
                .setTopic("test-topic")
                .setFileName("000000.log")
                .setFileOffset(0)
                .setData(com.google.protobuf.ByteString.copyFromUtf8("hello"))
                .setIsLastChunkForFile(false)
                .build();

        IncrementalSnapshotChunkResponse response = raftNode.handleIncrementalSnapshotChunk(chunk);
        assertEquals(2, response.getTerm());
        assertEquals(2, raftNode.getCurrentTerm());
        assertEquals("node3", raftNode.getLeaderId());
        assertEquals(RaftState.FOLLOWER, raftNode.getState());
        assertTrue(response.getSuccess());

        // And the Done request
        IncrementalSnapshotDoneRequest doneReq = IncrementalSnapshotDoneRequest.newBuilder()
                .setTerm(2)
                .setLeaderId("node3")
                .setLastIncludedIndex(50)
                .setLastIncludedTerm(2)
                .build();
        
        IncrementalSnapshotDoneResponse doneResponse = raftNode.handleIncrementalSnapshotDone(doneReq);
        assertEquals(2, doneResponse.getTerm());
        assertTrue(doneResponse.getSuccess());
    }

    @Test
    void rejectsIncrementalSnapshotChunkFromOlderTerm() {
        // Set node term to 3
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(3).setLeaderId("node3").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build());

        IncrementalSnapshotChunk chunk = IncrementalSnapshotChunk.newBuilder()
                .setTerm(2)
                .setLeaderId("node2")
                .setTopic("test-topic")
                .setFileName("000000.log")
                .setFileOffset(0)
                .setData(com.google.protobuf.ByteString.copyFromUtf8("hello"))
                .build();

        IncrementalSnapshotChunkResponse response = raftNode.handleIncrementalSnapshotChunk(chunk);

        assertEquals(3, response.getTerm());
        assertEquals(3, raftNode.getCurrentTerm());
        assertEquals("node3", raftNode.getLeaderId(), "Leader should not change on older term request");
        assertFalse(response.getSuccess());
    }

    // ===========================
    //  Compaction Tests
    // ===========================

    @Test
    void testLogCompactionTriggersOnHighCommitIndex() throws Exception {
        // Set raftCompactThreshold to 5 via reflection for fast testing
        java.lang.reflect.Field thresholdField = RaftNode.class.getDeclaredField("raftCompactThreshold");
        thresholdField.setAccessible(true);
        thresholdField.set(raftNode, 5);

        // Access RaftLog via reflection
        java.lang.reflect.Field logField = RaftNode.class.getDeclaredField("raftLog");
        logField.setAccessible(true);
        RaftLog log = (RaftLog) logField.get(raftNode);

        // Append 20 entries to log so that (lastApplied - threshold) - startIndex >= threshold
        java.util.List<RaftEntry> entries = new java.util.ArrayList<>();
        for (int i = 1; i <= 20; i++) {
            entries.add(RaftEntry.newBuilder()
                    .setIndex(i)
                    .setTerm(1)
                    .setTopic("test-topic")
                    .setPayload(com.google.protobuf.ByteString.copyFromUtf8("data-" + i))
                    .setCommandType(RaftCommandType.MESSAGE)
                    .build());
        }
        log.append(entries);

        // Set commitIndex to 20
        java.lang.reflect.Field commitField = RaftNode.class.getDeclaredField("commitIndex");
        commitField.setAccessible(true);
        commitField.set(raftNode, 20L);

        // Invoke private applyCommitted method
        java.lang.reflect.Method applyMethod = RaftNode.class.getDeclaredMethod("applyCommitted");
        applyMethod.setAccessible(true);
        applyMethod.invoke(raftNode);

        // Wait up to 3 seconds for async compaction executor to complete
        long startNanos = System.nanoTime();
        while (log.getStartIndex() <= 1 && System.nanoTime() - startNanos < 3_000_000_000L) {
            Thread.sleep(50);
        }

        assertTrue(log.getStartIndex() > 1, "RaftLog startIndex should advance after compaction");
    }

    @Test
    void compactionDoesNotTrimTheLogPastASnapshotThatIsStillBeingSent() throws Exception {
        java.lang.reflect.Field thresholdField = RaftNode.class.getDeclaredField("raftCompactThreshold");
        thresholdField.setAccessible(true);
        thresholdField.set(raftNode, 5);
        java.lang.reflect.Field logField = RaftNode.class.getDeclaredField("raftLog");
        logField.setAccessible(true);
        RaftLog log = (RaftLog) logField.get(raftNode);
        java.lang.reflect.Field pinField = RaftNode.class.getDeclaredField("snapshotPinIndex");
        pinField.setAccessible(true);
        @SuppressWarnings("unchecked")
        java.util.Map<String, Long> pins = (java.util.Map<String, Long>) pinField.get(raftNode);

        // A snapshot of index 2 is in flight to some peer.
        pins.put("node2", 2L);

        java.util.List<RaftEntry> entries = new java.util.ArrayList<>();
        for (int i = 1; i <= 40; i++) {
            entries.add(RaftEntry.newBuilder().setIndex(i).setTerm(1).setTopic("test-topic")
                    .setPayload(com.google.protobuf.ByteString.copyFromUtf8("data-" + i))
                    .setCommandType(RaftCommandType.MESSAGE).build());
        }
        log.append(entries);
        java.lang.reflect.Field commitField = RaftNode.class.getDeclaredField("commitIndex");
        commitField.setAccessible(true);
        commitField.set(raftNode, 40L);
        java.lang.reflect.Method applyMethod = RaftNode.class.getDeclaredMethod("applyCommitted");
        applyMethod.setAccessible(true);
        applyMethod.invoke(raftNode);
        assertTrue(awaitCondition(() -> raftNode.getLastApplied() == 40, 5_000));
        Thread.sleep(500);

        assertTrue(log.getStartIndex() <= 3,
                "entries after the in-flight snapshot (index 2) must stay in the log, but it now starts at "
                        + log.getStartIndex());

        // Once the snapshot is done, compaction proceeds.
        pins.clear();
        commitField.set(raftNode, 41L);
        log.append(java.util.List.of(RaftEntry.newBuilder().setIndex(41).setTerm(1).setTopic("test-topic")
                .setPayload(com.google.protobuf.ByteString.copyFromUtf8("data-41"))
                .setCommandType(RaftCommandType.MESSAGE).build()));
        applyMethod.invoke(raftNode);
        assertTrue(awaitCondition(() -> log.getStartIndex() > 3, 5_000), "compaction resumes after the snapshot");
    }

    // ===========================
    //  RequestVote Tests (Standard Raft)
    // ===========================

    @Test
    void grantsRequestVoteToValidCandidate() {
        RequestVoteResponse response = raftNode.handleRequestVote(RequestVoteRequest.newBuilder()
                .setTerm(1).setCandidateId("node2").setLastLogIndex(0).setLastLogTerm(0).build());

        assertTrue(response.getVoteGranted());
        assertEquals(1, response.getTerm());
        assertEquals(1, raftNode.getCurrentTerm());
    }

    @Test
    void rejectsRequestVoteIfAlreadyVotedInSameTerm() {
        raftNode.handleRequestVote(RequestVoteRequest.newBuilder()
                .setTerm(1).setCandidateId("node2").setLastLogIndex(0).setLastLogTerm(0).build());

        RequestVoteResponse response = raftNode.handleRequestVote(RequestVoteRequest.newBuilder()
                .setTerm(1).setCandidateId("node3").setLastLogIndex(0).setLastLogTerm(0).build());

        assertFalse(response.getVoteGranted());
        assertEquals(1, response.getTerm());
    }

    @Test
    void requestVoteStepsDownOnHigherTerm() {
        // First set node to term 5 by receiving a heartbeat
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(5).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build());
        assertEquals(5, raftNode.getCurrentTerm());

        // RequestVote with term=10 should cause step-down to term 10
        // (standard Raft — no lease interference)
        // Wait for heartbeat lease to expire
        try { Thread.sleep(2500); } catch (InterruptedException ignored) {}

        RequestVoteResponse response = raftNode.handleRequestVote(RequestVoteRequest.newBuilder()
                .setTerm(10).setCandidateId("node3").setLastLogIndex(0).setLastLogTerm(0).build());

        assertEquals(10, raftNode.getCurrentTerm(), "Must step down to higher term per Raft §5.1");
        assertTrue(response.getVoteGranted());
    }

    @Test
    void rejectsRequestVoteWithStaleLog() {
        // Give node1 a log entry at term 5
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(5).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0)
                .addEntries(RaftEntry.newBuilder().setTerm(5).setIndex(1).setTopic("t")
                        .setPayload(com.google.protobuf.ByteString.copyFromUtf8("data")).setTimestamp(1).build())
                .build());

        // Wait for heartbeat lease to expire
        try { Thread.sleep(2500); } catch (InterruptedException ignored) {}

        // Candidate with stale log (term 3, index 0) should be rejected
        RequestVoteResponse response = raftNode.handleRequestVote(RequestVoteRequest.newBuilder()
                .setTerm(6).setCandidateId("node3").setLastLogIndex(0).setLastLogTerm(3).build());

        assertFalse(response.getVoteGranted(), "Should reject candidate with stale log");
    }

    // ===========================
    //  Pre-Vote Tests (§9.6)
    // ===========================

    @Test
    void preVoteRejectedByLeader() throws InterruptedException {
        // Make node1 become leader
        registerAllHandlers(true, true, true);
        raftNode.start();
        Thread.sleep(8500);
        assertEquals(RaftState.LEADER, raftNode.getState(), "Node should be leader");

        // A restarting node sends PreVote — leader must reject
        PreVoteResponse response = raftNode.handlePreVote(PreVoteRequest.newBuilder()
                .setTerm(raftNode.getCurrentTerm() + 1)
                .setCandidateId("node3")
                .setLastLogIndex(0).setLastLogTerm(0)
                .build());

        assertFalse(response.getVoteGranted(), "Leader must reject pre-vote — it IS the leader");
    }

    @Test
    void preVoteRejectedByFollowerWithRecentHeartbeat() {
        // Follower receives a heartbeat — sets lastHeartbeatReceivedMs
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(5).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build());

        // Immediately send PreVote — should be rejected (leader is alive)
        PreVoteResponse response = raftNode.handlePreVote(PreVoteRequest.newBuilder()
                .setTerm(6).setCandidateId("node3")
                .setLastLogIndex(0).setLastLogTerm(0)
                .build());

        assertFalse(response.getVoteGranted(),
                "Follower must reject pre-vote when it heard from the leader recently");
    }

    @Test
    void preVoteGrantedByFollowerWithStaleHeartbeat() throws InterruptedException {
        // Follower receives a heartbeat, then lease expires
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(5).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build());

        // Wait for heartbeat lease to expire (> ELECTION_TIMEOUT_MIN_MS = 150ms)
        Thread.sleep(2500);

        // Now PreVote should be granted (no recent heartbeat = leader might be dead)
        PreVoteResponse response = raftNode.handlePreVote(PreVoteRequest.newBuilder()
                .setTerm(6).setCandidateId("node3")
                .setLastLogIndex(0).setLastLogTerm(0)
                .build());

        assertTrue(response.getVoteGranted(),
                "Follower should grant pre-vote when leader heartbeat is stale");
    }

    @Test
    void preVoteRejectedWithStaleTerm() {
        // Set node to term 5
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(5).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build());

        // Wait for lease to expire
        try { Thread.sleep(2500); } catch (InterruptedException ignored) {}

        // PreVote with proposedTerm=3 (behind node's term=5) — must reject
        PreVoteResponse response = raftNode.handlePreVote(PreVoteRequest.newBuilder()
                .setTerm(3).setCandidateId("node3")
                .setLastLogIndex(0).setLastLogTerm(0)
                .build());

        assertFalse(response.getVoteGranted(), "Must reject pre-vote with stale term");
        assertEquals(5, response.getTerm(), "Response should include current term");
    }

    @Test
    void preVoteRejectedWithStaleLog() throws InterruptedException {
        // Give node1 a log entry at term 5
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(5).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0)
                .addEntries(RaftEntry.newBuilder().setTerm(5).setIndex(1).setTopic("t")
                        .setPayload(com.google.protobuf.ByteString.copyFromUtf8("data")).setTimestamp(1).build())
                .build());

        // Wait for heartbeat lease to expire
        Thread.sleep(2500);

        // PreVote with stale log (term 3) — must reject even though heartbeat is stale
        PreVoteResponse response = raftNode.handlePreVote(PreVoteRequest.newBuilder()
                .setTerm(6).setCandidateId("node3")
                .setLastLogIndex(0).setLastLogTerm(3)
                .build());

        assertFalse(response.getVoteGranted(),
                "Must reject pre-vote when candidate's log is behind");
    }

    @Test
    void preVoteDoesNotMutateState() {
        // Set known state
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(5).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build());

        long termBefore = raftNode.getCurrentTerm();
        RaftState stateBefore = raftNode.getState();
        String leaderBefore = raftNode.getLeaderId();

        // Wait for lease to expire so pre-vote is actually processed
        try { Thread.sleep(2500); } catch (InterruptedException ignored) {}

        // Send pre-vote with higher term
        raftNode.handlePreVote(PreVoteRequest.newBuilder()
                .setTerm(10).setCandidateId("node3")
                .setLastLogIndex(0).setLastLogTerm(0)
                .build());

        // State must be COMPLETELY unchanged — Pre-Vote is read-only
        assertEquals(termBefore, raftNode.getCurrentTerm(), "Pre-vote must NOT change currentTerm");
        assertEquals(stateBefore, raftNode.getState(), "Pre-vote must NOT change state");
        assertEquals(leaderBefore, raftNode.getLeaderId(), "Pre-vote must NOT change leaderId");
    }

    @Test
    void preVoteGrantedWithEqualLog() throws InterruptedException {
        // Node has empty log at term 5
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(5).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build());

        // Wait for lease expiry
        Thread.sleep(2500);

        // Candidate with same (empty) log — should be granted
        PreVoteResponse response = raftNode.handlePreVote(PreVoteRequest.newBuilder()
                .setTerm(6).setCandidateId("node3")
                .setLastLogIndex(0).setLastLogTerm(0)
                .build());

        assertTrue(response.getVoteGranted(),
                "Should grant pre-vote when candidate's log is equally up-to-date");
    }

    @Test
    void freshNodeGrantsPreVote() {
        // A fresh node (term=0, no leader, no heartbeat) should grant pre-votes
        PreVoteResponse response = raftNode.handlePreVote(PreVoteRequest.newBuilder()
                .setTerm(1).setCandidateId("node2")
                .setLastLogIndex(0).setLastLogTerm(0)
                .build());

        assertTrue(response.getVoteGranted(),
                "Fresh node with no leader should grant pre-vote");
    }

    // ===========================
    //  Election Flow Tests
    // ===========================

    @Test
    void electionTimeoutTriggersPreVoteThenElection() throws InterruptedException {
        AtomicInteger preVotesSent = new AtomicInteger(0);
        AtomicInteger votesSent = new AtomicInteger(0);

        for (String peerId : List.of("node2", "node3")) {
            raftNode.registerPreVoteHandler(peerId, req -> {
                preVotesSent.incrementAndGet();
                return PreVoteResponse.newBuilder().setTerm(req.getTerm() - 1).setVoteGranted(true).build();
            });
            raftNode.registerVoteHandler(peerId, req -> {
                votesSent.incrementAndGet();
                return RequestVoteResponse.newBuilder().setTerm(req.getTerm()).setVoteGranted(false).build();
            });
            raftNode.registerAppendHandler(peerId, req ->
                AppendEntriesResponse.newBuilder().setTerm(req.getTerm()).setSuccess(true).setMatchIndex(0).build()
            );
        }

        raftNode.start();
        // Startup grace = 900ms + normal timeout ~225ms + some buffer
        Thread.sleep(8500);

        assertTrue(preVotesSent.get() > 0, "Should have sent PreVote RPCs before real election");
        assertTrue(votesSent.get() > 0, "Should have sent real RequestVote after pre-vote succeeded");
        assertTrue(raftNode.getCurrentTerm() > 0, "Term should be incremented after pre-vote + election");
    }

    @Test
    void winsElectionAndBecomesLeader() throws InterruptedException {
        registerAllHandlers(true, true, true);
        raftNode.start();
        Thread.sleep(8500);

        assertEquals(RaftState.LEADER, raftNode.getState());
        assertEquals(nodeId, raftNode.getLeaderId());
    }

    @Test
    void failedPreVoteDoesNotIncrementTerm() throws InterruptedException {
        // Pre-votes rejected, real votes never sent
        AtomicInteger votesSent = new AtomicInteger(0);

        for (String peerId : List.of("node2", "node3")) {
            raftNode.registerPreVoteHandler(peerId, req ->
                PreVoteResponse.newBuilder().setTerm(req.getTerm() - 1).setVoteGranted(false).build()
            );
            raftNode.registerVoteHandler(peerId, req -> {
                votesSent.incrementAndGet();
                return RequestVoteResponse.newBuilder().setTerm(req.getTerm()).setVoteGranted(false).build();
            });
            raftNode.registerAppendHandler(peerId, req ->
                AppendEntriesResponse.newBuilder().setTerm(req.getTerm()).setSuccess(true).setMatchIndex(0).build()
            );
        }

        raftNode.start();
        Thread.sleep(8500);

        assertEquals(0, raftNode.getCurrentTerm(),
                "Term must NOT be incremented when pre-vote fails — this is the core Pre-Vote guarantee");
        assertEquals(0, votesSent.get(),
                "Real RequestVote should never be sent when pre-vote fails");
    }

    // ===========================
    //  Quorum Check Tests
    // ===========================

    @Test
    void stepsDownWhenQuorumIsLost() throws InterruptedException {
        registerAllHandlers(true, true, true);
        raftNode.start();
        Thread.sleep(8500);
        assertEquals(RaftState.LEADER, raftNode.getState());

        // Simulate complete network partition — all RPCs throw exceptions.
        // When handler.apply() throws, replicateTo catches it and returns
        // WITHOUT updating lastContactTime (line 552 is skipped).
        raftNode.registerAppendHandler("node2", req -> { throw new RuntimeException("unreachable"); });
        raftNode.registerAppendHandler("node3", req -> { throw new RuntimeException("unreachable"); });
        raftNode.registerPreVoteHandler("node2", req -> { throw new RuntimeException("unreachable"); });
        raftNode.registerPreVoteHandler("node3", req -> { throw new RuntimeException("unreachable"); });
        raftNode.registerVoteHandler("node2", req -> { throw new RuntimeException("unreachable"); });
        raftNode.registerVoteHandler("node3", req -> { throw new RuntimeException("unreachable"); });

        // Wait for quorum loss detection.
        // becomeLeader() seeds lastContactTime for all peers to 'now' and schedules
        // checkQuorum every 900ms. The quorum window is 900ms.
        // Need: staleness > 900ms, i.e., we need at least one full check cycle
        // AFTER the contacts go stale. With generous buffer for scheduling jitter.
        boolean steppedDown = false;
        for (int i = 0; i < 40; i++) {
            Thread.sleep(500);
            if (raftNode.getState() != RaftState.LEADER) {
                steppedDown = true;
                break;
            }
        }

        assertTrue(steppedDown, "Leader should step down after losing quorum");
    }

    // ===========================
    //  Edge Cases & Backpressure
    // ===========================

    @Test
    void proposalQueueOverflowBackpressure() throws Exception {
        // Set state to LEADER via reflection so proposeAsync passes leader check
        java.lang.reflect.Field stateField = RaftNode.class.getDeclaredField("state");
        stateField.setAccessible(true);
        stateField.set(raftNode, RaftState.LEADER);

        // Access proposalQueue field via reflection
        java.lang.reflect.Field field = RaftNode.class.getDeclaredField("proposalQueue");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        java.util.concurrent.BlockingQueue<Object> queue = (java.util.concurrent.BlockingQueue<Object>) field.get(raftNode);

        Class<?> prClass = Class.forName("com.drmq.broker.raft.RaftNode$ProposalRequest");
        java.lang.reflect.Constructor<?> ctor = prClass.getDeclaredConstructor(String.class, java.util.List.class, java.util.concurrent.CompletableFuture.class);
        ctor.setAccessible(true);
        Object dummyReq = ctor.newInstance("test-topic", java.util.List.of(), new java.util.concurrent.CompletableFuture<>());

        // Fill proposalQueue to max capacity (10,000) with dummy ProposalRequest objects
        while (queue.offer(dummyReq)) {
            // fill until full
        }

        // Propose message while queue is full
        java.util.concurrent.CompletableFuture<Long> future =
                raftNode.proposeAsync("test-topic", "overflow-data".getBytes(java.nio.charset.StandardCharsets.UTF_8), null, System.currentTimeMillis());

        assertTrue(future.isCompletedExceptionally(), "Should fail immediately when proposal queue is full");
        java.util.concurrent.ExecutionException ex = assertThrows(java.util.concurrent.ExecutionException.class, future::get);
        assertTrue(ex.getCause().getMessage().contains("Proposal queue full"), "Exception message should indicate queue overflow");
    }

    @Test
    void followerLogTruncationOnConflictingTerm() throws Exception {
        // Appends initial entries at Term 1: Index 1..5
        AppendEntriesRequest reqInitial = AppendEntriesRequest.newBuilder()
                .setTerm(1).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0)
                .addEntries(RaftEntry.newBuilder().setTerm(1).setIndex(1).setTopic("t1").setPayload(com.google.protobuf.ByteString.copyFromUtf8("e1")).build())
                .addEntries(RaftEntry.newBuilder().setTerm(1).setIndex(2).setTopic("t1").setPayload(com.google.protobuf.ByteString.copyFromUtf8("e2")).build())
                .addEntries(RaftEntry.newBuilder().setTerm(1).setIndex(3).setTopic("t1").setPayload(com.google.protobuf.ByteString.copyFromUtf8("e3")).build())
                .addEntries(RaftEntry.newBuilder().setTerm(1).setIndex(4).setTopic("t1").setPayload(com.google.protobuf.ByteString.copyFromUtf8("e4")).build())
                .addEntries(RaftEntry.newBuilder().setTerm(1).setIndex(5).setTopic("t1").setPayload(com.google.protobuf.ByteString.copyFromUtf8("e5")).build())
                .build();
        assertTrue(raftNode.handleAppendEntries(reqInitial).getSuccess());
        assertEquals(5, raftNode.getRaftLog().getLastIndex());

        // Now new leader (node3) at Term 2 sends AppendEntries starting at prevLogIndex=2, prevLogTerm=1
        // with new entries for index 3, 4 at Term 2 (conflicting with index 3, 4, 5 at Term 1)
        AppendEntriesRequest reqConflict = AppendEntriesRequest.newBuilder()
                .setTerm(2).setLeaderId("node3").setPrevLogIndex(2).setPrevLogTerm(1).setLeaderCommit(4)
                .addEntries(RaftEntry.newBuilder().setTerm(2).setIndex(3).setTopic("t1").setPayload(com.google.protobuf.ByteString.copyFromUtf8("e3-new")).build())
                .addEntries(RaftEntry.newBuilder().setTerm(2).setIndex(4).setTopic("t1").setPayload(com.google.protobuf.ByteString.copyFromUtf8("e4-new")).build())
                .build();

        AppendEntriesResponse resp = raftNode.handleAppendEntries(reqConflict);
        assertTrue(resp.getSuccess(), "Follower should accept new entries from leader at higher term");
        assertEquals(4, raftNode.getRaftLog().getLastIndex(), "Conflicting entries beyond index 4 should be truncated");
        assertEquals(2, raftNode.getRaftLog().getEntry(3).getTerm(), "Entry 3 should be updated to Term 2");
        assertEquals(2, raftNode.getRaftLog().getEntry(4).getTerm(), "Entry 4 should be updated to Term 2");
        assertNull(raftNode.getRaftLog().getEntry(5), "Entry 5 should be truncated");
    }

    // ---- stepDown safety ----

    private void invokeStepDown(long term) throws Exception {
        var m = RaftNode.class.getDeclaredMethod("stepDown", long.class);
        m.setAccessible(true);
        m.invoke(raftNode, term);
    }

    private RequestVoteRequest voteReq(String candidate, long term) {
        return RequestVoteRequest.newBuilder()
                .setTerm(term).setCandidateId(candidate).setLastLogIndex(0).setLastLogTerm(0).build();
    }

    @Test
    void stepDownInSameTermKeepsVoteSoNoSecondVoteIsGranted() throws Exception {
        assertTrue(raftNode.handleRequestVote(voteReq("node2", 5)).getVoteGranted());

        invokeStepDown(5); // e.g. quorum-loss stepdown: same term

        assertEquals(5, raftNode.getCurrentTerm());
        assertFalse(raftNode.handleRequestVote(voteReq("node3", 5)).getVoteGranted(),
                "must not vote twice in the same term");
        assertTrue(raftNode.handleRequestVote(voteReq("node2", 5)).getVoteGranted(),
                "re-granting to the same candidate is allowed");
    }

    @Test
    void stepDownToStaleTermDoesNotRollBackCurrentTerm() throws Exception {
        raftNode.handleRequestVote(voteReq("node2", 7));

        invokeStepDown(3);

        assertEquals(7, raftNode.getCurrentTerm());
        assertFalse(raftNode.handleRequestVote(voteReq("node3", 7)).getVoteGranted());
    }

    @Test
    void stepDownToHigherTermClearsVote() throws Exception {
        raftNode.handleRequestVote(voteReq("node2", 5));

        invokeStepDown(6);

        assertEquals(6, raftNode.getCurrentTerm());
        assertTrue(raftNode.handleRequestVote(voteReq("node3", 6)).getVoteGranted());
    }

    // ---- idle heartbeat reply handling ----

    @Test
    void idleLeaderStepsDownOnHigherTermHeartbeatReply() throws InterruptedException {
        registerAllHandlers(true, true, true);
        java.util.concurrent.atomic.AtomicBoolean deposed = new java.util.concurrent.atomic.AtomicBoolean(false);
        for (String peerId : List.of("node2", "node3")) {
            raftNode.registerHeartbeatHandler(peerId, req -> AppendEntriesResponse.newBuilder()
                    .setTerm(deposed.get() ? req.getTerm() + 10 : req.getTerm())
                    .setSuccess(!deposed.get()).setMatchIndex(0).build());
        }
        raftNode.start();
        awaitState(RaftState.LEADER, 30_000);

        deposed.set(true);

        assertTrue(awaitCondition(() -> raftNode.getState() != RaftState.LEADER, 10_000),
                "an idle leader must step down when a heartbeat reply carries a higher term");
        assertTrue(raftNode.getCurrentTerm() >= 10);
    }

    @Test
    void followerCommitIndexNeverMovesBackwards() {
        List<RaftEntry> entries = new java.util.ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            entries.add(RaftEntry.newBuilder().setIndex(i).setTerm(1).setTopic("t")
                    .setCommandType(RaftCommandType.OFFSET_COMMIT).setConsumerGroup("g").setOffsetValue(i).build());
        }
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("node2")
                .setPrevLogIndex(0).setPrevLogTerm(0).addAllEntries(entries).setLeaderCommit(10).build());
        assertEquals(10, raftNode.getCommitIndex());

        // Delayed/reordered RPC: it only covers entries 1..2, but its leaderCommit (12) is still
        // ahead of our commitIndex (10), so the "advance" branch runs with a smaller candidate.
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("node2")
                .setPrevLogIndex(0).setPrevLogTerm(0).addAllEntries(entries.subList(0, 2)).setLeaderCommit(12).build());

        assertTrue(raftNode.getCommitIndex() >= 10, "commitIndex regressed to " + raftNode.getCommitIndex());
    }

    @Test
    void newLeaderAppendsNoopEntryInItsTerm() throws InterruptedException {
        registerAllHandlers(true, true, true);
        raftNode.start();
        awaitState(RaftState.LEADER, 30_000);

        RaftEntry first = raftNode.getRaftLog().getEntry(1);
        assertNotNull(first, "leader must append a no-op on election");
        assertEquals(RaftCommandType.NOOP, first.getCommandType());
        assertEquals(raftNode.getCurrentTerm(), first.getTerm());
    }

    // ===========================
    //  Test helpers (polling instead of fixed sleeps)
    // ===========================

    private static boolean awaitCondition(java.util.function.BooleanSupplier cond, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return true;
            try { Thread.sleep(20); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return false; }
        }
        return cond.getAsBoolean();
    }

    private void awaitState(RaftState expected, long timeoutMs) {
        assertTrue(awaitCondition(() -> raftNode.getState() == expected, timeoutMs),
                "node did not reach " + expected + " (was " + raftNode.getState() + ")");
    }

    @SuppressWarnings("unchecked")
    private <T> T field(String name) throws Exception {
        var f = RaftNode.class.getDeclaredField(name);
        f.setAccessible(true);
        return (T) f.get(raftNode);
    }

    private RaftEntry offsetEntry(long index, long term) {
        return RaftEntry.newBuilder().setIndex(index).setTerm(term).setTopic("t")
                .setCommandType(RaftCommandType.OFFSET_COMMIT).setConsumerGroup("g").setOffsetValue(index).build();
    }

    // ===========================
    //  No-op entry behaviour
    // ===========================

    @Test
    void followerAppliesNoopWithoutTouchingTheMessageStore() throws Exception {
        RaftEntry noop = RaftEntry.newBuilder().setIndex(1).setTerm(1).setCommandType(RaftCommandType.NOOP).build();
        long offsetBefore = messageStore.getCurrentOffset();

        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("node2")
                .setPrevLogIndex(0).setPrevLogTerm(0).addEntries(noop).setLeaderCommit(1).build());

        assertTrue(awaitCondition(() -> raftNode.getLastApplied() == 1, 5_000), "no-op must be applied");
        assertEquals(offsetBefore, messageStore.getCurrentOffset(), "no-op must not append a message");
        assertEquals(0, messageStore.getMessageCount(""), "no-op must not create a message");
    }

    @Test
    void leaderCommitsInheritedEntriesViaNoopWithoutAnyClientWrite() throws Exception {
        // Entry 1 comes from an earlier leader (term 1) and is NOT committed (leaderCommit = 0).
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("node2")
                .setPrevLogIndex(0).setPrevLogTerm(0).addEntries(offsetEntry(1, 1)).setLeaderCommit(0).build());
        assertEquals(0, raftNode.getCommitIndex());

        for (String peerId : List.of("node2", "node3")) {
            raftNode.registerPreVoteHandler(peerId, req ->
                    PreVoteResponse.newBuilder().setTerm(req.getTerm() - 1).setVoteGranted(true).build());
            raftNode.registerVoteHandler(peerId, req ->
                    RequestVoteResponse.newBuilder().setTerm(req.getTerm()).setVoteGranted(true).build());
            // Only this append handler (registerAllHandlers' would join the round-robin pool and
            // answer matchIndex=0 for half the RPCs).
            raftNode.registerAppendHandler(peerId, req -> AppendEntriesResponse.newBuilder()
                    .setTerm(req.getTerm()).setSuccess(true)
                    .setMatchIndex(req.getPrevLogIndex() + req.getEntriesCount()).build());
        }
        raftNode.start();
        awaitState(RaftState.LEADER, 30_000);

        // No client proposal is ever made. Without a no-op the inherited entry 1 would stay
        // uncommitted forever (a leader only commits entries of its own term by counting).
        assertTrue(awaitCondition(() -> raftNode.getCommitIndex() >= 2, 10_000),
                "inherited entry never committed; commitIndex=" + raftNode.getCommitIndex());
        assertTrue(awaitCondition(() -> raftNode.getLastApplied() >= 2, 10_000));
    }

    // ===========================
    //  Appender / apply loop / snapshot flag / persistence
    // ===========================

    @Test
    void appenderRunsRemainingTasksWhenOneTaskFails() throws Exception {
        raftNode.start();
        java.util.concurrent.LinkedBlockingQueue<Runnable> queue = field("logAppenderQueue");

        java.util.concurrent.CountDownLatch blockerRunning = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch survivor = new java.util.concurrent.CountDownLatch(1);

        queue.add(() -> {
            blockerRunning.countDown();
            try { release.await(); } catch (InterruptedException ignored) { }
        });
        assertTrue(blockerRunning.await(5, java.util.concurrent.TimeUnit.SECONDS));
        // The appender thread is now busy, so these two are drained together in the next batch.
        queue.add(() -> { throw new IllegalStateException("simulated non-monotonic append"); });
        queue.add(survivor::countDown);
        release.countDown();

        assertTrue(survivor.await(5, java.util.concurrent.TimeUnit.SECONDS),
                "a task queued behind a failing one was silently discarded");
    }

    @Test
    void applyLoopDoesNotSkipAnEntryItCannotRead() throws Exception {
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("node2")
                .setPrevLogIndex(0).setPrevLogTerm(0)
                .addEntries(offsetEntry(1, 1)).addEntries(offsetEntry(2, 1)).addEntries(offsetEntry(3, 1))
                .setLeaderCommit(3).build());
        assertTrue(awaitCondition(() -> raftNode.getLastApplied() == 3, 5_000));

        // Corrupt the situation: commitIndex points past what the log holds, so entry 4 is unreadable.
        var commit = RaftNode.class.getDeclaredField("commitIndex");
        commit.setAccessible(true);
        commit.setLong(raftNode, 6);
        var apply = RaftNode.class.getDeclaredMethod("applyCommitted");
        apply.setAccessible(true);
        apply.invoke(raftNode);
        Thread.sleep(500); // let the (single-threaded) apply executor run the pass

        assertEquals(3, raftNode.getLastApplied(),
                "lastApplied must not advance over an entry that could not be read");
    }

    @Test
    void snapshotFlagIsClearedWhenSyncIsAbandonedBecauseNotLeader() throws Exception {
        java.util.Map<String, Boolean> flags = field("snapshotInProgress");
        flags.put("node2", true); // what pipelinedReplicateTo does before dispatching the sync

        var sync = RaftNode.class.getDeclaredMethod("syncFollowerTier2", PeerAddress.class);
        sync.setAccessible(true);
        sync.invoke(raftNode, peer2); // node is a FOLLOWER, so the sync bails out early

        assertFalse(flags.getOrDefault("node2", false),
                "peer would stay permanently excluded from replication and counted as live");
    }

    @Test
    void persistedTermMatchesMemoryAfterConcurrentSaves() throws Exception {
        var save = RaftNode.class.getDeclaredMethod("savePersistentState");
        save.setAccessible(true);
        java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean(false);
        Thread saver = new Thread(() -> {
            while (!stop.get()) {
                try { save.invoke(raftNode); } catch (Exception ignored) { }
            }
        });
        saver.start();
        for (int term = 1; term <= 300; term++) {
            raftNode.handleRequestVote(voteReq("node2", term)); // persists term+vote each time
        }
        stop.set(true);
        saver.join();
        save.invoke(raftNode); // final quiescent save

        java.util.Properties props = new java.util.Properties();
        try (var in = java.nio.file.Files.newInputStream(tempDir.resolve("raft").resolve("state.properties"))) {
            props.load(in);
        }
        assertEquals(raftNode.getCurrentTerm(), Long.parseLong(props.getProperty("currentTerm")));
        assertEquals("node2", props.getProperty("votedFor"));
    }

    @Test
    void nodeWithSnapshotOnlyLogRefusesVoteToCandidateWithStaleLog() throws Exception {
        // Everything up to index 10 (term 3) lives in a snapshot; the raft log itself is empty.
        raftNode.getRaftLog().installSnapshotBoundary(10, 3);

        RequestVoteRequest stale = RequestVoteRequest.newBuilder().setTerm(4).setCandidateId("node2")
                .setLastLogIndex(5).setLastLogTerm(1).build();

        assertFalse(raftNode.handleRequestVote(stale).getVoteGranted(),
                "must not vote for a candidate whose log is behind our snapshot");
    }

    // ===========================
    //  Snapshot install vs. apply thread
    // ===========================

    @Test
    void snapshotInstallWaitsForApplyThreadAndRejectsAppendEntriesMeanwhile() throws Exception {
        java.util.concurrent.ExecutorService applyExecutor = field("applyExecutor");
        java.util.concurrent.CountDownLatch applyBusy = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        // Simulate an apply pass that is still running when the snapshot arrives.
        applyExecutor.execute(() -> {
            applyBusy.countDown();
            try { release.await(); } catch (InterruptedException ignored) { }
        });
        assertTrue(applyBusy.await(5, java.util.concurrent.TimeUnit.SECONDS));

        IncrementalSnapshotDoneRequest done = IncrementalSnapshotDoneRequest.newBuilder()
                .setTerm(1).setLeaderId("node2").setLastIncludedIndex(50).setLastIncludedTerm(1).build();
        java.util.concurrent.atomic.AtomicReference<IncrementalSnapshotDoneResponse> result =
                new java.util.concurrent.atomic.AtomicReference<>();
        Thread installer = new Thread(() -> result.set(raftNode.handleIncrementalSnapshotDone(done)));
        installer.start();

        Thread.sleep(500);
        assertTrue(installer.isAlive(),
                "install must wait for the in-flight apply pass instead of swapping state concurrently");
        assertEquals(0, raftNode.getLastApplied(), "state must not be replaced while the apply thread is busy");

        AppendEntriesResponse during = raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(1).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0)
                .addEntries(offsetEntry(1, 1)).setLeaderCommit(0).build());
        assertFalse(during.getSuccess(), "AppendEntries must be rejected while a snapshot is being installed");

        release.countDown();
        installer.join(10_000);
        assertFalse(installer.isAlive());
        assertTrue(result.get().getSuccess());
        assertEquals(50, raftNode.getLastApplied());
        assertEquals(50, raftNode.getCommitIndex());
        assertEquals(51, raftNode.getRaftLog().getStartIndex());

        // normal replication resumes once the install is finished
        AppendEntriesResponse after = raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(1).setLeaderId("node2").setPrevLogIndex(50).setPrevLogTerm(1)
                .addEntries(offsetEntry(51, 1)).setLeaderCommit(51).build());
        assertTrue(after.getSuccess());
    }

    @Test
    void snapshotInstallIsSkippedWhenEntriesWereAlreadyAppliedPastIt() throws Exception {
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("node2")
                .setPrevLogIndex(0).setPrevLogTerm(0)
                .addEntries(offsetEntry(1, 1)).addEntries(offsetEntry(2, 1)).addEntries(offsetEntry(3, 1))
                .setLeaderCommit(3).build());
        assertTrue(awaitCondition(() -> raftNode.getLastApplied() == 3, 5_000));

        IncrementalSnapshotDoneResponse resp = raftNode.handleIncrementalSnapshotDone(
                IncrementalSnapshotDoneRequest.newBuilder().setTerm(1).setLeaderId("node2")
                        .setLastIncludedIndex(2).setLastIncludedTerm(1).build());

        assertTrue(resp.getSuccess());
        assertEquals(3, raftNode.getLastApplied(), "an older snapshot must never move lastApplied backwards");
        assertEquals(1, raftNode.getRaftLog().getStartIndex(), "log must not be truncated by an older snapshot");
    }

    @Test
    void anOlderSnapshotsStagedFilesAreDiscardedSoARestartCannotActivateThem() throws Exception {
        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("node2")
                .setPrevLogIndex(0).setPrevLogTerm(0)
                .addEntries(offsetEntry(1, 1)).addEntries(offsetEntry(2, 1)).addEntries(offsetEntry(3, 1))
                .setLeaderCommit(3).build());
        assertTrue(awaitCondition(() -> raftNode.getLastApplied() == 3, 5_000));
        assertTrue(sendChunk("orders", "00000000000000000000.log").getSuccess());
        assertTrue(java.nio.file.Files.exists(tempDir.resolve(".snapshot-tmp")));

        raftNode.handleIncrementalSnapshotDone(IncrementalSnapshotDoneRequest.newBuilder().setTerm(1)
                .setLeaderId("node2").setLastIncludedIndex(2).setLastIncludedTerm(1).build());

        assertFalse(java.nio.file.Files.exists(tempDir.resolve(".snapshot-tmp")), "staged files of a skipped snapshot must go");
    }

    @Test
    void aSnapshotWhoseStagedFilesDoNotMatchTheManifestIsRejectedAndLeavesTheNodeUntouched() throws Exception {
        assertTrue(sendChunk("orders", "00000000000000000000.log").getSuccess());   // 1 byte staged

        IncrementalSnapshotDoneResponse resp = raftNode.handleIncrementalSnapshotDone(
                IncrementalSnapshotDoneRequest.newBuilder().setTerm(1).setLeaderId("node2")
                        .setLastIncludedIndex(50).setLastIncludedTerm(1)
                        .putFileManifest("orders/00000000000000000000.log", 4096L).build());

        assertFalse(resp.getSuccess(), "an incomplete transfer must not be accepted");
        assertEquals(0, raftNode.getLastApplied());
        assertFalse(java.nio.file.Files.exists(tempDir.resolve("orders")), "nothing was moved into the data directory");
        assertFalse(java.nio.file.Files.exists(tempDir.resolve(".snapshot-tmp")));
    }

    @Test
    void theFirstChunkOfAFileDropsLeftoversFromAnAbandonedAttempt() throws Exception {
        java.nio.file.Path leftover = tempDir.resolve(".snapshot-tmp").resolve("orders").resolve("00000000000000000000.log");
        java.nio.file.Files.createDirectories(leftover.getParent());
        java.nio.file.Files.write(leftover, new byte[1000]);

        assertTrue(sendChunk("orders", "00000000000000000000.log").getSuccess());   // offset 0, 1 byte

        assertEquals(1, java.nio.file.Files.size(leftover), "a longer leftover must not survive past the new transfer's end");
    }

    // ===========================
    //  Snapshot chunk path validation
    // ===========================

    private IncrementalSnapshotChunkResponse sendChunk(String topic, String file) {
        return raftNode.handleIncrementalSnapshotChunk(IncrementalSnapshotChunk.newBuilder()
                .setTerm(1).setLeaderId("node2").setTopic(topic).setFileName(file).setFileOffset(0)
                .setData(com.google.protobuf.ByteString.copyFromUtf8("x")).build());
    }

    @Test
    void snapshotChunkWithPathTraversalIsRejectedAndWritesNothingOutsideStaging() throws Exception {
        Path outside = tempDir.resolveSibling("drmq-escape-" + System.nanoTime() + ".txt");
        try {
            String[][] hostile = {
                    {"../..", "x"}, {"..", "pwned.log"}, {"topic", "../escape.log"},
                    {"topic", "../../" + outside.getFileName()}, {"a/b", "c.log"}, {"topic", "a/b.log"},
                    {"/etc", "passwd"}, {"topic", "/tmp/abs.log"}, {"topic", ".."}, {"", "f.log"},
                    {"topic", ""}, {".", "f.log"}, {"topic", "a\\b.log"},
            };
            for (String[] h : hostile) {
                assertFalse(sendChunk(h[0], h[1]).getSuccess(), "accepted topic='" + h[0] + "' file='" + h[1] + "'");
            }
            assertFalse(java.nio.file.Files.exists(outside));
            assertFalse(java.nio.file.Files.exists(tempDir.resolve("escape.log")));
            assertFalse(java.nio.file.Files.exists(tempDir.resolve("pwned.log")));
        } finally {
            java.nio.file.Files.deleteIfExists(outside);
        }
    }

    @Test
    void snapshotChunkWithOrdinaryNamesIsStagedUnderSnapshotTmp() {
        assertTrue(sendChunk("dlq.group.my-topic", "00000000000000000000.log").getSuccess());
        assertTrue(java.nio.file.Files.exists(
                tempDir.resolve(".snapshot-tmp").resolve("dlq.group.my-topic").resolve("00000000000000000000.log")));
    }

    @Test
    void latePreVoteGrantsAreIgnoredOnceALeaderHasBeenHeardFrom() throws Exception {
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        AtomicInteger realVotesSent = new AtomicInteger();
        for (String peerId : List.of("node2", "node3")) {
            raftNode.registerPreVoteHandler(peerId, req -> {
                try { release.await(); } catch (InterruptedException ignored) { }
                return PreVoteResponse.newBuilder().setTerm(0).setVoteGranted(true).build();
            });
            raftNode.registerVoteHandler(peerId, req -> {
                realVotesSent.incrementAndGet();
                return RequestVoteResponse.newBuilder().setTerm(req.getTerm()).setVoteGranted(true).build();
            });
        }
        raftNode.start();
        var startPreVote = RaftNode.class.getDeclaredMethod("startPreVote");
        startPreVote.setAccessible(true);
        startPreVote.invoke(raftNode); // pre-vote requests are now in flight and blocked

        Thread.sleep(50);
        // A live leader (same term) contacts us before the pre-vote replies come back.
        assertTrue(raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(0).setLeaderId("node2")
                .setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0).build()).getSuccess());

        release.countDown();
        Thread.sleep(700);

        assertEquals(0, realVotesSent.get(), "late pre-vote grants must not trigger an election");
        assertEquals(0, raftNode.getCurrentTerm());
        assertEquals(RaftState.FOLLOWER, raftNode.getState());
    }

    @Test
    void proposalFailsFastInsteadOfBlockingWhenAppenderQueueIsFull() throws Exception {
        var stateField = RaftNode.class.getDeclaredField("state");
        stateField.setAccessible(true);
        stateField.set(raftNode, RaftState.LEADER); // appender thread is not running: queue never drains
        java.util.concurrent.LinkedBlockingQueue<Runnable> queue = field("logAppenderQueue");
        while (queue.remainingCapacity() > 0) queue.add(() -> { });

        java.util.concurrent.CompletableFuture<Long> proposal = java.util.concurrent.CompletableFuture
                .supplyAsync(() -> raftNode.proposeOffsetCommitAsync("g", "t", 1L))
                .thenCompose(f -> f);

        // Old behaviour: the proposing thread blocks forever in queue.put() while holding the node
        // lock; the lock itself is then unusable. New behaviour: fail fast and stay usable.
        try {
            proposal.get(3, java.util.concurrent.TimeUnit.SECONDS);
            fail("expected backpressure failure");
        } catch (java.util.concurrent.ExecutionException expected) {
            assertTrue(expected.getCause().getMessage().contains("queue full"), expected.getCause().getMessage());
        } catch (java.util.concurrent.TimeoutException e) {
            fail("proposal blocked on a full appender queue");
        }
        long nextIdx = field("uncommittedNextIndex");
        assertEquals(1, nextIdx, "the index consumed by the failed proposal must be rolled back");
        assertNotNull(raftNode.handleRequestVote(voteReq("node2", 1)), "node lock must still be usable");
    }

    @Test
    void committedEntryWithInvalidTopicIsRejectedInsteadOfPanicking() throws Exception {
        RaftEntry bad = RaftEntry.newBuilder().setIndex(1).setTerm(1).setTopic("raft")
                .setPayload(com.google.protobuf.ByteString.copyFromUtf8("x"))
                .setCommandType(RaftCommandType.MESSAGE).setBaseOffset(0).build();
        RaftEntry good = RaftEntry.newBuilder().setIndex(2).setTerm(1).setTopic("orders")
                .setPayload(com.google.protobuf.ByteString.copyFromUtf8("y"))
                .setCommandType(RaftCommandType.MESSAGE).setBaseOffset(1).build();

        raftNode.handleAppendEntries(AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("node2")
                .setPrevLogIndex(0).setPrevLogTerm(0).addEntries(bad).addEntries(good).setLeaderCommit(2).build());

        // Every node rejects the bad entry the same way, so the state machine must carry on past it
        // (in production the old behaviour was System.exit on all nodes, again on every restart).
        assertTrue(awaitCondition(() -> raftNode.getLastApplied() == 2, 5_000),
                "apply loop stopped at the rejected entry; lastApplied=" + raftNode.getLastApplied());
        // lastApplied advances just before the entry is applied, so wait for the effect itself.
        assertTrue(awaitCondition(() -> messageStore.getMessageCount("orders") == 1, 5_000));
        assertEquals(0, messageStore.getMessageCount("raft"));
    }
}
