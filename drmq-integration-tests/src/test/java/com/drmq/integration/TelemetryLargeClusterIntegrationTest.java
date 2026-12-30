package com.drmq.integration;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.BrokerServer;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/** The dashboard feed must list every member of a cluster, not just the first two peers. */
class TelemetryLargeClusterIntegrationTest {

    private static final int N = 5;
    private static final int BASE = 19920;

    @TempDir Path tempDir;
    private final BrokerServer[] brokers = new BrokerServer[N];
    private WebSocketClient client;

    @AfterEach
    void stop() {
        if (client != null) client.close();
        for (BrokerServer b : brokers) if (b != null) b.shutdown();
    }

    @Test
    void aFiveBrokerClusterIsReportedAsFiveNodes() throws Exception {
        for (int i = 0; i < N; i++) {
            List<PeerAddress> peers = new ArrayList<>();
            for (int j = 0; j < N; j++) if (j != i) peers.add(new PeerAddress("b" + (j + 1), "localhost", BASE + j));
            brokers[i] = new BrokerServer(new BrokerConfig("b" + (i + 1), BASE + i, tempDir.resolve("d" + i).toString(), peers));
            brokers[i].startAsync();
        }
        long end = System.currentTimeMillis() + 30_000;
        int leader = -1;
        while (leader < 0 && System.currentTimeMillis() < end) {
            for (int i = 0; i < N; i++) if (brokers[i].getRaftNode() != null && brokers[i].getRaftNode().isLeader()) leader = i;
            Thread.sleep(100);
        }
        assertTrue(leader >= 0, "no leader elected");

        AtomicReference<JsonObject> frame = new AtomicReference<>();
        client = new WebSocketClient(new URI("ws://127.0.0.1:" + (BASE + leader + 200))) {
            @Override public void onOpen(ServerHandshake h) {}
            @Override public void onMessage(String m) { frame.set(JsonParser.parseString(m).getAsJsonObject()); }
            @Override public void onClose(int code, String reason, boolean remote) {}
            @Override public void onError(Exception e) {}
        };
        assertTrue(client.connectBlocking(5, java.util.concurrent.TimeUnit.SECONDS));
        end = System.currentTimeMillis() + 10_000;
        while (frame.get() == null && System.currentTimeMillis() < end) Thread.sleep(100);
        assertNotNull(frame.get(), "no telemetry frame");
        assertEquals(N, frame.get().getAsJsonArray("nodes").size(), "every cluster member must be listed: " + frame.get().get("nodes"));
    }
}
