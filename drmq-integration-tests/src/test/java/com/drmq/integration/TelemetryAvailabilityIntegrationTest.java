package com.drmq.integration;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.BrokerServer;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/** The dashboard's WebSocket must come up even if its port is briefly unavailable when the broker starts. */
class TelemetryAvailabilityIntegrationTest {

    private static final int PORT = 19960;
    private static final int WS_PORT = PORT + 200;

    @TempDir Path tempDir;
    private BrokerServer broker;

    @AfterEach
    void stop() {
        if (broker != null) broker.shutdown();
    }

    private static String firstFrame(long timeoutMs) throws Exception {
        CountDownLatch got = new CountDownLatch(1);
        AtomicReference<String> frame = new AtomicReference<>();
        WebSocketClient c = new WebSocketClient(new URI("ws://127.0.0.1:" + WS_PORT)) {
            @Override public void onOpen(ServerHandshake h) {}
            @Override public void onMessage(String m) { frame.compareAndSet(null, m); got.countDown(); }
            @Override public void onClose(int code, String reason, boolean remote) {}
            @Override public void onError(Exception e) {}
        };
        try {
            c.connect();
            return got.await(timeoutMs, TimeUnit.MILLISECONDS) ? frame.get() : null;
        } finally {
            c.close();
        }
    }

    @Test
    void telemetryComesUpOnceAPortThatWasBusyAtStartupIsReleased() throws Exception {
        ServerSocket squatter = new ServerSocket();
        squatter.bind(new InetSocketAddress(WS_PORT));
        try {
            broker = new BrokerServer(new BrokerConfig("solo", PORT, tempDir.resolve("data").toString(), List.of()));
            broker.startAsync();
            Thread.sleep(3_000);
            assertNull(firstFrame(1_500), "nothing should be serving telemetry while the port is held");
        } finally {
            squatter.close();
        }
        String frame = null;
        long deadline = System.currentTimeMillis() + 20_000;
        while (frame == null && System.currentTimeMillis() < deadline) {
            frame = firstFrame(2_000); // a dashboard keeps trying; so does the test
        }
        assertNotNull(frame, "the broker never recovered its dashboard port after it was released");
        assertTrue(frame.contains("\"nodes\""), frame);
    }
}
