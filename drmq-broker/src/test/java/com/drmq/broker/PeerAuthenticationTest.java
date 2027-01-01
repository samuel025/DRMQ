package com.drmq.broker;

import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.persistence.LogManager;
import com.drmq.broker.raft.RaftNode;
import com.drmq.protocol.AppendEntriesRequest;
import com.drmq.protocol.AppendEntriesResponse;
import com.drmq.protocol.AuthRequest;
import com.drmq.protocol.AuthResponse;
import com.drmq.protocol.MessageEnvelope;
import com.drmq.protocol.MessageType;
import com.drmq.protocol.RequestVoteRequest;
import com.drmq.protocol.RequestVoteResponse;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PeerAuthenticationTest {

    private static final String CLIENT_TOKEN = "client-secret";
    private static final String PEER_TOKEN = "peer-secret";

    @TempDir
    Path dir;

    private LogManager logManager;
    private MessageStore store;
    private OffsetManager offsets;
    private RaftNode node;
    private ThreadPoolExecutor rpcExecutor;

    @BeforeEach
    void setUp() throws IOException {
        logManager = new LogManager(dir.toString());
        store = new MessageStore(logManager, new BrokerConfig(9092, dir.toString()));
        offsets = new OffsetManager(dir.toString());
        node = new RaftNode("node1", 9092,
                List.of(new PeerAddress("node2", "localhost", 9093), new PeerAddress("node3", "localhost", 9094)),
                store, offsets, dir);
        rpcExecutor = new ThreadPoolExecutor(2, 2, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(100));
    }

    @AfterEach
    void tearDown() throws IOException {
        node.stop();
        rpcExecutor.shutdownNow();
        logManager.close();
    }

    private EmbeddedChannel connection(String clientToken, String peerToken) {
        return new EmbeddedChannel(new ClientHandler(store, offsets, node, null, null,
                rpcExecutor, clientToken, peerToken));
    }

    private static ByteBuf frame(MessageType type, com.google.protobuf.MessageLite payload) {
        return Unpooled.wrappedBuffer(MessageEnvelope.newBuilder().setType(type).setPayload(payload.toByteString())
                .setCorrelationId(1).build().toByteArray());
    }

    private static MessageEnvelope request(EmbeddedChannel ch, MessageType type, com.google.protobuf.MessageLite payload) throws Exception {
        ch.writeInbound(frame(type, payload));
        long end = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < end) {
            ch.runPendingTasks();
            ByteBuf out = ch.readOutbound();
            if (out != null) {
                byte[] bytes = new byte[out.readableBytes()];
                out.readBytes(bytes);
                out.release();
                return MessageEnvelope.parseFrom(bytes);
            }
            Thread.sleep(10);
        }
        throw new AssertionError("no response to " + type);
    }

    private static MessageEnvelope authenticate(EmbeddedChannel ch, String token) throws Exception {
        return request(ch, MessageType.AUTH_REQUEST, AuthRequest.newBuilder().setToken(token).build());
    }

    private static AppendEntriesRequest heartbeat(String leader, long term) {
        return AppendEntriesRequest.newBuilder().setTerm(term).setLeaderId(leader).setPrevLogIndex(0).setPrevLogTerm(0).build();
    }

    @Test
    void aClientWithoutThePeerTokenCannotSendRaftRpcs() throws Exception {
        EmbeddedChannel ch = connection(null, PEER_TOKEN);
        MessageEnvelope response = request(ch, MessageType.APPEND_ENTRIES_REQUEST, heartbeat("node2", 99));

        assertEquals(MessageType.AUTH_RESPONSE, response.getType());
        assertFalse(AuthResponse.parseFrom(response.getPayload()).getSuccess());
        assertEquals(0, node.getCurrentTerm(), "a refused RPC must not move the term");
    }

    @Test
    void aVoteRequestFromAClientIsRefusedToo() throws Exception {
        EmbeddedChannel ch = connection(null, PEER_TOKEN);
        MessageEnvelope response = request(ch, MessageType.REQUEST_VOTE_REQUEST,
                RequestVoteRequest.newBuilder().setTerm(99).setCandidateId("node2").build());

        assertEquals(MessageType.AUTH_RESPONSE, response.getType());
        assertEquals(0, node.getCurrentTerm());
    }

    @Test
    void aConnectionThatPresentsThePeerTokenMaySendRaftRpcs() throws Exception {
        EmbeddedChannel ch = connection(null, PEER_TOKEN);
        assertTrue(AuthResponse.parseFrom(authenticate(ch, PEER_TOKEN).getPayload()).getSuccess());

        MessageEnvelope response = request(ch, MessageType.APPEND_ENTRIES_REQUEST, heartbeat("node2", 3));

        assertEquals(MessageType.APPEND_ENTRIES_RESPONSE, response.getType());
        assertTrue(AppendEntriesResponse.parseFrom(response.getPayload()).getSuccess());
        assertEquals(3, node.getCurrentTerm());
    }

    @Test
    void theClientTokenDoesNotGrantPeerAccessWhenAPeerTokenIsSet() throws Exception {
        EmbeddedChannel ch = connection(CLIENT_TOKEN, PEER_TOKEN);
        assertTrue(AuthResponse.parseFrom(authenticate(ch, CLIENT_TOKEN).getPayload()).getSuccess());

        MessageEnvelope response = request(ch, MessageType.APPEND_ENTRIES_REQUEST, heartbeat("node2", 99));

        assertEquals(MessageType.AUTH_RESPONSE, response.getType());
        assertFalse(AuthResponse.parseFrom(response.getPayload()).getSuccess());
        assertEquals(0, node.getCurrentTerm());
    }

    @Test
    void thePeerTokenAlsoPassesAuthenticationWhenAClientTokenIsSet() throws Exception {
        EmbeddedChannel ch = connection(CLIENT_TOKEN, PEER_TOKEN);
        assertTrue(AuthResponse.parseFrom(authenticate(ch, PEER_TOKEN).getPayload()).getSuccess());

        MessageEnvelope response = request(ch, MessageType.APPEND_ENTRIES_REQUEST, heartbeat("node3", 4));

        assertEquals(MessageType.APPEND_ENTRIES_RESPONSE, response.getType());
        assertEquals(4, node.getCurrentTerm());
    }

    @Test
    void aWrongTokenDoesNotMakeAConnectionAPeer() throws Exception {
        EmbeddedChannel ch = connection(null, PEER_TOKEN);
        authenticate(ch, "guess");

        MessageEnvelope response = request(ch, MessageType.APPEND_ENTRIES_REQUEST, heartbeat("node2", 99));

        assertEquals(MessageType.AUTH_RESPONSE, response.getType());
        assertEquals(0, node.getCurrentTerm());
    }

    @Test
    void withoutAPeerTokenRaftRpcsStillWorkAsBefore() throws Exception {
        EmbeddedChannel ch = connection(null, null);

        MessageEnvelope response = request(ch, MessageType.APPEND_ENTRIES_REQUEST, heartbeat("node2", 5));

        assertEquals(MessageType.APPEND_ENTRIES_RESPONSE, response.getType());
        assertEquals(5, node.getCurrentTerm());
    }

    @Test
    void aSenderThatIsNotAConfiguredPeerIsIgnoredEvenWithTheRightToken() throws Exception {
        EmbeddedChannel ch = connection(null, PEER_TOKEN);
        authenticate(ch, PEER_TOKEN);

        MessageEnvelope vote = request(ch, MessageType.REQUEST_VOTE_REQUEST,
                RequestVoteRequest.newBuilder().setTerm(99).setCandidateId("intruder").build());
        assertFalse(RequestVoteResponse.parseFrom(vote.getPayload()).getVoteGranted());

        MessageEnvelope append = request(ch, MessageType.APPEND_ENTRIES_REQUEST, heartbeat("intruder", 99));
        assertFalse(AppendEntriesResponse.parseFrom(append.getPayload()).getSuccess());

        assertEquals(0, node.getCurrentTerm(), "an unknown sender must not be able to change the term");
    }

    @Test
    void thePeerTokenIsReadFromTheCommandLine() {
        BrokerConfig config = BrokerConfig.fromArgs(new String[]{"--port", "9999", "--peer-token", "abc"});
        assertNotNull(config.getPeerToken());
        assertEquals("abc", config.getPeerToken());
        assertTrue(config.isPeerAuthEnabled());
    }
}
