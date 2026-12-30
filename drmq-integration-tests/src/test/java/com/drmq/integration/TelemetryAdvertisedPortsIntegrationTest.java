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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/** With a non-default telemetry offset on every broker, the addresses a broker advertises for its peers must follow it. */
class TelemetryAdvertisedPortsIntegrationTest {

    private static final int[] PORTS = {19900, 19901, 19902};
    private static final int WS_OFFSET = 500; // instead of the default 200

    @TempDir Path tempDir;
    private final BrokerServer[] brokers = new BrokerServer[3];
    private WebSocketClient client;

    @AfterEach
    void stop() {
        if (client != null) client.close();
        for (BrokerServer b : brokers) if (b != null) b.shutdown();
    }

    @Test
    void peerTelemetryAddressesFollowAnOverriddenWsPort() throws Exception {
        for (int i = 0; i < 3; i++) {
            List<PeerAddress> peers = new ArrayList<>();
            for (int j = 0; j < 3; j++) if (j != i) peers.add(new PeerAddress("b" + (j + 1), "localhost", PORTS[j]));
            BrokerConfig cfg = new BrokerConfig("b" + (i + 1), "localhost", PORTS[i], PORTS[i] + WS_OFFSET, tempDir.resolve("d" + i).toString(),
                    peers, true, 9096, "/metrics", 100 * 1024 * 1024L, 7L * 24 * 60 * 60 * 1000, 1000L, 5, "dlq.", false, true, null, null, null);
            brokers[i] = new BrokerServer(cfg);
            brokers[i].startAsync();
        }
        long end = System.currentTimeMillis() + 30_000;
        int leader = -1;
        while (leader < 0 && System.currentTimeMillis() < end) {
            for (int i = 0; i < 3; i++) if (brokers[i].getRaftNode() != null && brokers[i].getRaftNode().isLeader()) leader = i;
            Thread.sleep(100);
        }
        assertTrue(leader >= 0, "no leader elected");

        AtomicReference<JsonObject> frame = new AtomicReference<>();
        client = new WebSocketClient(new URI("ws://127.0.0.1:" + (PORTS[leader] + WS_OFFSET))) {
            @Override public void onOpen(ServerHandshake h) {}
            @Override public void onMessage(String m) { frame.set(JsonParser.parseString(m).getAsJsonObject()); }
            @Override public void onClose(int code, String reason, boolean remote) {}
            @Override public void onError(Exception e) {}
        };
        assertTrue(client.connectBlocking(5, TimeUnit.SECONDS), "the overridden telemetry port is not serving");
        end = System.currentTimeMillis() + 10_000;
        while (frame.get() == null && System.currentTimeMillis() < end) Thread.sleep(100);
        assertNotNull(frame.get());

        for (JsonElement e : frame.get().getAsJsonArray("nodes")) {
            JsonObject n = e.getAsJsonObject();
            int port = n.get("port").getAsInt();
            assertEquals(port + WS_OFFSET, n.get("wsPort").getAsInt(), "wsPort of " + n.get("id"));
            assertTrue(n.get("wsUrl").getAsString().endsWith(":" + (port + WS_OFFSET)), "wsUrl of " + n.get("id") + ": " + n.get("wsUrl"));
        }
    }
}
