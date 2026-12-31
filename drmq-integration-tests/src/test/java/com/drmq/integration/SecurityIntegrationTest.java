package com.drmq.integration;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.BrokerServer;
import com.drmq.client.DRMQConsumer;
import com.drmq.client.DRMQConsumer.ConsumedMessage;
import com.drmq.client.DRMQProducer;
import com.drmq.protocol.AuthRequest;
import com.drmq.protocol.AuthResponse;
import com.drmq.protocol.MessageEnvelope;
import com.drmq.protocol.MessageType;
import com.drmq.protocol.ProduceRequest;
import com.drmq.protocol.security.ConnectionSecurity;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** TLS and the shared-token check, on one broker and across a three-broker cluster (which also covers Raft peers). */
class SecurityIntegrationTest {

    @TempDir
    Path tempDir;

    private static final String CERT = resource("tls/server-cert.pem");
    private static final String KEY = resource("tls/server-key.pem");
    private static final String TOKEN = "s3cret-token";
    private static final int SINGLE_PORT = 19995;
    private static final int[] CLUSTER_PORTS = {19996, 19997, 19998};

    private final List<BrokerServer> brokers = new ArrayList<>();

    private static String resource(String name) {
        try {
            return Paths.get(SecurityIntegrationTest.class.getClassLoader().getResource(name).toURI()).toString();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @AfterEach
    void stop() {
        brokers.forEach(BrokerServer::shutdown);
    }

    private BrokerServer startSingle(boolean tls, String token) throws Exception {
        BrokerConfig config = new BrokerConfig(SINGLE_PORT, tempDir.resolve("single").toString());
        if (tls) config.setTls(CERT, KEY, null);
        config.setAuthToken(token);
        BrokerServer broker = new BrokerServer(config);
        broker.startAsync();
        brokers.add(broker);
        Thread.sleep(500);
        return broker;
    }

    private static List<String> readAll(String bootstrap, ConnectionSecurity security, String topic) throws Exception {
        List<String> out = new ArrayList<>();
        try (DRMQConsumer c = new DRMQConsumer(bootstrap)) {
            c.setGroupMode(false);
            c.setSecurity(security);
            c.connect();
            c.subscribe(topic, 0L);
            for (int i = 0; i < 20 && out.size() < 5; i++) {
                for (ConsumedMessage m : c.poll(100, 300)) out.add(new String(m.payload()));
            }
        }
        return out;
    }

    private static void produce(String bootstrap, ConnectionSecurity security, String topic, int count) throws Exception {
        try (DRMQProducer p = new DRMQProducer(bootstrap)) {
            p.setSecurity(security);
            p.connect();
            List<CompletableFuture<?>> fs = new ArrayList<>();
            for (int i = 0; i < count; i++) fs.add(p.send(topic, ("m" + i).getBytes()));
            for (var f : fs) f.get(20, TimeUnit.SECONDS);
        }
    }

    /** One frame out, one frame back, on a raw socket (no client library, so nothing sends a token for us). */
    private static MessageEnvelope exchange(Socket socket, MessageEnvelope request) throws IOException {
        DataOutputStream out = new DataOutputStream(socket.getOutputStream());
        DataInputStream in = new DataInputStream(socket.getInputStream());
        byte[] bytes = request.toByteArray();
        out.writeInt(bytes.length);
        out.write(bytes);
        out.flush();
        byte[] reply = new byte[in.readInt()];
        in.readFully(reply);
        return MessageEnvelope.parseFrom(reply);
    }

    private static MessageEnvelope produceRequest() {
        return MessageEnvelope.newBuilder().setType(MessageType.PRODUCE_REQUEST)
                .setPayload(ProduceRequest.newBuilder().setTopic("t").setPayload(ByteString.copyFromUtf8("x")).build().toByteString())
                .build();
    }

    @Test
    void withoutATokenSetEveryoneIsAcceptedAsBefore() throws Exception {
        startSingle(false, null);
        produce("localhost:" + SINGLE_PORT, ConnectionSecurity.NONE, "t", 5);
        assertEquals(5, readAll("localhost:" + SINGLE_PORT, ConnectionSecurity.NONE, "t").size());
    }

    @Test
    void aClientWithTheRightTokenWorks() throws Exception {
        startSingle(false, TOKEN);
        ConnectionSecurity security = ConnectionSecurity.of(null, TOKEN);
        produce("localhost:" + SINGLE_PORT, security, "t", 5);
        assertEquals(5, readAll("localhost:" + SINGLE_PORT, security, "t").size());
    }

    @Test
    void aClientWithTheWrongTokenIsRefusedAtConnect() throws Exception {
        startSingle(false, TOKEN);
        try (DRMQProducer p = new DRMQProducer("localhost:" + SINGLE_PORT)) {
            p.setSecurity(ConnectionSecurity.of(null, "not-the-token"));
            IOException e = assertThrows(IOException.class, p::connect);
            assertTrue(e.getMessage().contains("Authentication failed"), e.getMessage());
        }
    }

    @Test
    void aConnectionThatSendsNoTokenCannotDoAnythingAndIsClosed() throws Exception {
        BrokerServer broker = startSingle(false, TOKEN);
        try (Socket socket = new Socket("localhost", SINGLE_PORT)) {
            socket.setSoTimeout(5000);
            MessageEnvelope reply = exchange(socket, produceRequest());
            assertEquals(MessageType.AUTH_RESPONSE, reply.getType());
            assertFalse(AuthResponse.parseFrom(reply.getPayload()).getSuccess());
            assertEquals(-1, socket.getInputStream().read(), "the broker should close the connection");
        }
        assertTrue(readAllQuietly(broker).isEmpty(), "the unauthenticated produce must not have been stored");
    }

    @Test
    void raftTrafficWithoutTheTokenIsRefusedToo() throws Exception {
        startSingle(false, TOKEN);
        try (Socket socket = new Socket("localhost", SINGLE_PORT)) {
            socket.setSoTimeout(5000);
            MessageEnvelope vote = MessageEnvelope.newBuilder().setType(MessageType.REQUEST_VOTE_REQUEST).build();
            assertEquals(MessageType.AUTH_RESPONSE, exchange(socket, vote).getType());
        }
    }

    @Test
    void tokenSentOverARawSocketUnlocksTheConnection() throws Exception {
        startSingle(false, TOKEN);
        try (Socket socket = new Socket("localhost", SINGLE_PORT)) {
            socket.setSoTimeout(5000);
            MessageEnvelope auth = MessageEnvelope.newBuilder().setType(MessageType.AUTH_REQUEST)
                    .setPayload(AuthRequest.newBuilder().setToken(TOKEN).build().toByteString()).build();
            assertTrue(AuthResponse.parseFrom(exchange(socket, auth).getPayload()).getSuccess());
            assertEquals(MessageType.PRODUCE_RESPONSE, exchange(socket, produceRequest()).getType());
        }
    }

    @Test
    void tlsWithATrustedCertificateWorksAndPlainTcpToATlsPortDoesNot() throws Exception {
        startSingle(true, TOKEN);
        ConnectionSecurity trusting = ConnectionSecurity.tlsTrusting(Paths.get(CERT), TOKEN);
        produce("localhost:" + SINGLE_PORT, trusting, "t", 5);
        assertEquals(5, readAll("localhost:" + SINGLE_PORT, trusting, "t").size());

        try (DRMQProducer p = new DRMQProducer("localhost:" + SINGLE_PORT)) {
            p.setSecurity(ConnectionSecurity.of(null, TOKEN)); // right token, but no TLS
            assertThrows(IOException.class, p::connect);
        }
    }

    @Test
    void aClientThatDoesNotTrustTheCertificateRefusesToConnect() throws Exception {
        startSingle(true, null);
        try (DRMQProducer p = new DRMQProducer("localhost:" + SINGLE_PORT)) {
            p.setSecurity(ConnectionSecurity.tlsWithDefaultTrust(null)); // a self-signed certificate is not in the JVM's trust store
            IOException e = assertThrows(IOException.class, p::connect);
            assertFalse(e.getMessage().contains("Authentication"), "should fail on the certificate, not the token: " + e.getMessage());
        }
    }

    @Test
    void aClusterWithTlsAndATokenElectsALeaderAndReplicates() throws Exception {
        for (int i = 0; i < 3; i++) {
            List<PeerAddress> peers = new ArrayList<>();
            for (int j = 0; j < 3; j++) if (j != i) peers.add(new PeerAddress("b" + (j + 1), "localhost", CLUSTER_PORTS[j]));
            BrokerConfig config = new BrokerConfig("b" + (i + 1), CLUSTER_PORTS[i], tempDir.resolve("c" + i).toString(), peers);
            config.setTls(CERT, KEY, CERT); // the brokers trust the same certificate when they dial each other
            config.setAuthToken(TOKEN);
            BrokerServer b = new BrokerServer(config);
            b.startAsync();
            brokers.add(b);
        }
        long end = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < end && brokers.stream().noneMatch(b -> b.getRaftNode() != null && b.getRaftNode().isLeader())) {
            Thread.sleep(100);
        }
        assertTrue(brokers.stream().anyMatch(b -> b.getRaftNode().isLeader()), "no leader: the brokers could not talk to each other over TLS with the token");
        Thread.sleep(1500);

        String bootstrap = "localhost:" + CLUSTER_PORTS[0] + ",localhost:" + CLUSTER_PORTS[1] + ",localhost:" + CLUSTER_PORTS[2];
        ConnectionSecurity security = ConnectionSecurity.tlsTrusting(Paths.get(CERT), TOKEN);
        produce(bootstrap, security, "t", 5);
        Thread.sleep(1000);
        List<String> viaBootstrap = readAll(bootstrap, security, "t");
        assertEquals(5, viaBootstrap.size(), "read via bootstrap: " + viaBootstrap);
        // Every broker, not just the leader, holds the data: replication worked over the secured peer links.
        for (int port : CLUSTER_PORTS) {
            List<String> onBroker = readAll("localhost:" + port, security, "t");
            assertEquals(5, onBroker.size(), "broker on port " + port + ": " + onBroker);
        }
    }

    @Test
    void withAPeerTokenTheBrokersStillFormAClusterAndAClientCannotActAsAPeer() throws Exception {
        String peerToken = "only-the-brokers-know-this";
        for (int i = 0; i < 3; i++) {
            List<PeerAddress> peers = new ArrayList<>();
            for (int j = 0; j < 3; j++) if (j != i) peers.add(new PeerAddress("b" + (j + 1), "localhost", CLUSTER_PORTS[j]));
            BrokerConfig config = new BrokerConfig("b" + (i + 1), CLUSTER_PORTS[i], tempDir.resolve("p" + i).toString(), peers);
            config.setAuthToken(TOKEN);
            config.setPeerToken(peerToken);
            BrokerServer b = new BrokerServer(config);
            b.startAsync();
            brokers.add(b);
        }
        long end = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < end && brokers.stream().noneMatch(b -> b.getRaftNode() != null && b.getRaftNode().isLeader())) {
            Thread.sleep(100);
        }
        BrokerServer leader = brokers.stream().filter(b -> b.getRaftNode().isLeader()).findFirst()
                .orElseThrow(() -> new AssertionError("no leader: the brokers could not authenticate to each other with the peer token"));
        Thread.sleep(1500);

        String bootstrap = "localhost:" + CLUSTER_PORTS[0] + ",localhost:" + CLUSTER_PORTS[1] + ",localhost:" + CLUSTER_PORTS[2];
        ConnectionSecurity clientSecurity = ConnectionSecurity.of(null, TOKEN);
        produce(bootstrap, clientSecurity, "t", 5);
        Thread.sleep(1000);
        for (int port : CLUSTER_PORTS) {
            assertEquals(5, readAll("localhost:" + port, clientSecurity, "t").size(), "broker on port " + port);
        }

        long termBefore = leader.getRaftNode().getCurrentTerm();
        int leaderPort = CLUSTER_PORTS[brokers.indexOf(leader)];
        try (Socket socket = new Socket("localhost", leaderPort)) {
            socket.setSoTimeout(5000);
            MessageEnvelope auth = MessageEnvelope.newBuilder().setType(MessageType.AUTH_REQUEST)
                    .setPayload(AuthRequest.newBuilder().setToken(TOKEN).build().toByteString()).build();
            assertTrue(AuthResponse.parseFrom(exchange(socket, auth).getPayload()).getSuccess());

            MessageEnvelope takeover = MessageEnvelope.newBuilder().setType(MessageType.APPEND_ENTRIES_REQUEST)
                    .setPayload(com.drmq.protocol.AppendEntriesRequest.newBuilder()
                            .setTerm(termBefore + 100).setLeaderId("b2").setPrevLogIndex(0).setPrevLogTerm(0).build().toByteString())
                    .build();
            MessageEnvelope response = exchange(socket, takeover);
            assertEquals(MessageType.AUTH_RESPONSE, response.getType());
            assertFalse(AuthResponse.parseFrom(response.getPayload()).getSuccess());
        }
        Thread.sleep(500);
        assertTrue(leader.getRaftNode().isLeader(), "a client with only the client token deposed the leader");
        assertEquals(termBefore, leader.getRaftNode().getCurrentTerm());
    }

    private static int adminStatus(String authorization) throws Exception {
        java.net.http.HttpRequest.Builder request = java.net.http.HttpRequest.newBuilder(
                java.net.URI.create("http://localhost:" + (SINGLE_PORT + 300) + "/api/topics"));
        if (authorization != null) request.header("Authorization", authorization);
        return java.net.http.HttpClient.newHttpClient()
                .send(request.build(), java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    @Test
    void theAdminApiUsesTheBrokersTokenAndTheBuiltInDefaultStopsWorking() throws Exception {
        startSingle(false, TOKEN);
        assertEquals(401, adminStatus(null), "no credentials");
        assertEquals(403, adminStatus("Bearer admin-secret-token"), "the well-known default must not work once a token is set");
        assertEquals(403, adminStatus("Bearer wrong"));
        assertEquals(200, adminStatus("Bearer " + TOKEN));
    }

    private List<String> readAllQuietly(BrokerServer broker) {
        try {
            return broker.getMessageStore().getMessages("t", 0, 10).stream().map(m -> m.getPayload().toStringUtf8()).toList();
        } catch (Exception e) {
            return List.of();
        }
    }
}
