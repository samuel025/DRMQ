package com.drmq.broker;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PeerTelemetryPortTest {
    @Test
    void theDefaultOffsetIs200() {
        assertEquals(9093 + 200, TelemetryWebSocketServer.peerTelemetryPort(9093, 9092, 9292));
    }

    @Test
    void aUniformWsPortOverrideIsFollowedForPeers() {
        assertEquals(9093 + 500, TelemetryWebSocketServer.peerTelemetryPort(9093, 9092, 9592));
    }

    @Test
    void anUnknownLocalPortFallsBackToTheDefaultOffset() {
        assertEquals(9093 + 200, TelemetryWebSocketServer.peerTelemetryPort(9093, 0, 0));
    }
}
