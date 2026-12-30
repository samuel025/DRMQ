package com.drmq.integration;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.BrokerServer;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import com.drmq.client.DRMQConsumer;
import com.drmq.client.DRMQProducer;

import static org.junit.jupiter.api.Assertions.*;

/** What each broker's dashboard feed says about its peers: only the leader knows, and it must notice a dead one. */
class TelemetryLivenessIntegrationTest {

    private static final int[] PORTS = {19940, 19941, 19942};

    @TempDir Path tempDir;
    private final BrokerServer[] brokers = new BrokerServer[3];
    private final List<WebSocketClient> clients = new ArrayList<>();

    private void start(int i) throws Exception {
        List<PeerAddress> peers = new ArrayList<>();
        for (int j = 0; j < 3; j++) if (j != i) peers.add(new PeerAddress("b" + (j + 1), "localhost", PORTS[j]));
        brokers[i] = new BrokerServer(new BrokerConfig("b" + (i + 1), PORTS[i], tempDir.resolve("d" + i).toString(), peers));
        brokers[i].startAsync();
    }

    @AfterEach
    void stop() {
        for (WebSocketClient c : clients) c.close();
        for (BrokerServer b : brokers) if (b != null) b.shutdown();
    }

    private int leader() {
        for (int i = 0; i < 3; i++) {
            if (brokers[i] != null && brokers[i].getRaftNode() != null && brokers[i].getRaftNode().isLeader()) return i;
        }
        return -1;
    }

    private AtomicReference<JsonObject> watch(int i) throws Exception {
        AtomicReference<JsonObject> latest = new AtomicReference<>();
        WebSocketClient c = new WebSocketClient(new URI("ws://127.0.0.1:" + (PORTS[i] + 200))) {
            @Override public void onOpen(ServerHandshake h) {}
            @Override public void onMessage(String m) { latest.set(JsonParser.parseString(m).getAsJsonObject()); }
            @Override public void onClose(int code, String reason, boolean remote) {}
            @Override public void onError(Exception e) {}
        };
        clients.add(c);
        assertTrue(c.connectBlocking(5, java.util.concurrent.TimeUnit.SECONDS), "could not reach the telemetry port of b" + (i + 1));
        return latest;
    }

    private static JsonObject peer(JsonObject frame, String id) {
        for (JsonElement e : frame.getAsJsonArray("nodes")) {
            JsonObject n = e.getAsJsonObject();
            if (n.get("id").getAsString().equals(id)) return n;
        }
        throw new AssertionError("no node " + id + " in " + frame);
    }

    private static void waitFor(String what, long ms, java.util.function.BooleanSupplier c) throws Exception {
        long end = System.currentTimeMillis() + ms;
        while (System.currentTimeMillis() < end) {
            try { if (c.getAsBoolean()) return; } catch (RuntimeException ignored) { /* frame not there yet */ }
            Thread.sleep(100);
        }
        fail("timed out waiting for " + what);
    }

    @Test
    void theLeaderReportsPeerReachabilityAndFollowersReportNothingTheyCannotKnow() throws Exception {
        for (int i = 0; i < 3; i++) start(i);
        waitFor("a leader", 20_000, () -> leader() >= 0);
        Thread.sleep(1500);
        try (DRMQProducer p = new DRMQProducer("localhost:" + PORTS[0] + ",localhost:" + PORTS[1] + ",localhost:" + PORTS[2])) {
            p.connect();
            for (int i = 0; i < 150; i++) p.send("t", ("m" + i).getBytes(StandardCharsets.UTF_8)).get();
        }
        int L = leader();
        int F1 = (L + 1) % 3, F2 = (L + 2) % 3;
        AtomicReference<JsonObject> leaderFeed = watch(L);
        AtomicReference<JsonObject> followerFeed = watch(F1);
        String f1 = "b" + (F1 + 1), f2 = "b" + (F2 + 1);

        // healthy: the leader vouches for both peers
        waitFor("the leader to report both peers reachable", 10_000, () ->
                peer(leaderFeed.get(), f1).get("reachable").getAsBoolean() && peer(leaderFeed.get(), f2).get("reachable").getAsBoolean());
        // a follower has no business describing its peers' replication state
        waitFor("a follower frame", 10_000, () -> followerFeed.get() != null);
        JsonObject seenByFollower = peer(followerFeed.get(), f2);
        assertFalse(seenByFollower.has("replicationLag"), "a follower must not report peer lag: " + seenByFollower);
        assertFalse(seenByFollower.has("reachable"), "a follower must not report peer reachability: " + seenByFollower);

        // stop one follower: the leader must say so, and only about that one
        brokers[F2].shutdown();
        brokers[F2] = null;
        waitFor("the leader to report the stopped follower unreachable", 15_000, () -> !peer(leaderFeed.get(), f2).get("reachable").getAsBoolean());
        assertEquals(-1, peer(leaderFeed.get(), f2).get("replicationLag").getAsLong());
        assertTrue(peer(leaderFeed.get(), f1).get("reachable").getAsBoolean(), "the live follower must stay reachable");
        assertTrue(peer(leaderFeed.get(), f1).get("replicationLag").getAsLong() >= 0);
    }

    @Test
    void connectionCountsComeFromWhatConnectionsDoAndPeersAreNotCountedAsClients() throws Exception {
        for (int i = 0; i < 3; i++) start(i);
        waitFor("a leader", 20_000, () -> leader() >= 0);
        Thread.sleep(1500);
        int L = leader();
        int F = (L + 1) % 3;
        AtomicReference<JsonObject> followerFeed = watch(F);
        AtomicReference<JsonObject> leaderFeed = watch(L);

        try (DRMQProducer p = new DRMQProducer("localhost:" + PORTS[L])) {
            p.connect();
            for (int i = 0; i < 20; i++) p.send("t", ("m" + i).getBytes(StandardCharsets.UTF_8)).get();

            try (DRMQConsumer c = new DRMQConsumer("localhost", PORTS[F])) {
                c.setGroupMode(false);
                c.connect();
                c.subscribe("t", 0L);
                c.poll(300, 10);

                waitFor("the follower to count its one consumer and no producer", 10_000, () -> {
                    JsonObject m = followerFeed.get().getAsJsonObject("metrics");
                    return m.get("activeConsumers").getAsInt() == 1 && m.get("activeProducers").getAsInt() == 0;
                });
                waitFor("the leader to count its one producer and no consumer", 10_000, () -> {
                    JsonObject m = leaderFeed.get().getAsJsonObject("metrics");
                    return m.get("activeProducers").getAsInt() == 1 && m.get("activeConsumers").getAsInt() == 0;
                });
            }
        }
    }
}
