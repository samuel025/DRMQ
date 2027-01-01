package com.drmq.broker.raft;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.MessageStore;
import com.drmq.broker.OffsetManager;
import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.AppendEntriesRequest;
import com.drmq.protocol.AppendEntriesResponse;
import com.drmq.protocol.RaftCommandType;
import com.drmq.protocol.RaftEntry;
import com.drmq.protocol.RequestVoteRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

class RaftSafetyTest {

    @TempDir
    Path tempDir;

    private final PeerAddress peer2 = new PeerAddress("node2", "localhost", 9093);
    private final PeerAddress peer3 = new PeerAddress("node3", "localhost", 9094);

    private LogManager logManager;
    private RaftNode node;

    @BeforeEach
    void open() throws IOException {
        node = newNode();
    }

    private RaftNode newNode() throws IOException {
        logManager = new LogManager(tempDir.toString());
        MessageStore store = new MessageStore(logManager, new BrokerConfig(9092, tempDir.toString()));
        return new RaftNode("node1", 9092, List.of(peer2, peer3), store, new OffsetManager(tempDir.toString()), tempDir);
    }

    @AfterEach
    void close() throws IOException {
        if (node != null) node.stop();
        Path raftDir = tempDir.resolve("raft");
        raftDir.toFile().setWritable(true);
        if (logManager != null) logManager.close();
    }

    private static RequestVoteRequest vote(String candidate, long term) {
        return RequestVoteRequest.newBuilder().setTerm(term).setCandidateId(candidate).setLastLogIndex(0).setLastLogTerm(0).build();
    }

    @Test
    void aVoteThatCannotBeWrittenToDiskIsRefusedAndNeverGivenToSomeoneElse() throws IOException {
        Path raftDir = tempDir.resolve("raft");
        raftDir.toFile().setWritable(false);
        assumeFalse(Files.isWritable(raftDir), "directory permissions are not enforced for this user");

        assertFalse(node.handleRequestVote(vote("node2", 5)).getVoteGranted());
        assertFalse(node.handleRequestVote(vote("node3", 5)).getVoteGranted(),
                "after refusing node2 the node must not hand its vote for this term to anyone else");

        raftDir.toFile().setWritable(true);
        assertTrue(node.handleRequestVote(vote("node2", 5)).getVoteGranted(), "a retry once the disk works is granted");
    }

    @Test
    void aGrantedVoteSurvivesARestart() throws IOException {
        assertTrue(node.handleRequestVote(vote("node2", 7)).getVoteGranted());
        node.stop();
        logManager.close();

        node = newNode();
        assertFalse(node.handleRequestVote(vote("node3", 7)).getVoteGranted(),
                "a restarted node must remember it already voted in this term");
        assertTrue(node.handleRequestVote(vote("node2", 7)).getVoteGranted());
    }

    @Test
    void theLogIsSyncedAfterTheNodeLockIsReleased() throws Exception {
        Path other = tempDir.resolve("other");
        Files.createDirectories(other);
        AtomicBoolean lockHeldDuringSync = new AtomicBoolean();
        AtomicInteger syncs = new AtomicInteger();

        Field lockField = RaftNode.class.getDeclaredField("lock");
        lockField.setAccessible(true);
        ReentrantLock nodeLock = (ReentrantLock) lockField.get(node);

        RaftLog spying = new RaftLog(other, true) {
            @Override
            public void sync() throws IOException {
                syncs.incrementAndGet();
                if (nodeLock.isHeldByCurrentThread()) lockHeldDuringSync.set(true);
                super.sync();
            }
        };
        Field logField = RaftNode.class.getDeclaredField("raftLog");
        logField.setAccessible(true);
        logField.set(node, spying);

        AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                .setTerm(1).setLeaderId("node2").setPrevLogIndex(0).setPrevLogTerm(0).setLeaderCommit(0)
                .addEntries(RaftEntry.newBuilder().setTerm(1).setIndex(1).setCommandType(RaftCommandType.NOOP))
                .build();
        AppendEntriesResponse response = node.handleAppendEntries(request);

        assertTrue(response.getSuccess());
        assertEquals(1, spying.getLastIndex());
        assertEquals(1, syncs.get(), "the appended entry must be synced before the reply");
        assertFalse(lockHeldDuringSync.get(), "the fsync must not run while the node-wide lock is held");
    }
}
