package com.drmq.integration;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.BrokerServer;
import com.drmq.client.DRMQConsumer;
import com.drmq.client.DRMQConsumer.ConsumedMessage;
import com.drmq.client.DRMQProducer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Leases live in the leader's memory. After a failover a consumer that commits for a lease the old leader granted must
 * be told so, and must not be able to move the group's offset past ranges other consumers are still processing.
 */
class GroupCommitAfterFailoverIntegrationTest {

    @TempDir
    Path tempDir;

    private static final int[] PORTS = {19980, 19981, 19982};
    private static final String BOOTSTRAP = "localhost:19980,localhost:19981,localhost:19982";
    private final BrokerServer[] brokers = new BrokerServer[3];

    private BrokerConfig config(int i) {
        List<PeerAddress> peers = new ArrayList<>();
        for (int j = 0; j < 3; j++) {
            if (j != i) peers.add(new PeerAddress("b" + (j + 1), "localhost", PORTS[j]));
        }
        return new BrokerConfig("b" + (i + 1), PORTS[i], tempDir.resolve("data-" + i).toString(), peers);
    }

    @AfterEach
    void stop() {
        for (BrokerServer b : brokers) if (b != null) b.shutdown();
    }

    private int leader() {
        for (int i = 0; i < 3; i++) {
            if (brokers[i] != null && brokers[i].getRaftNode() != null && brokers[i].getRaftNode().isLeader()) return i;
        }
        return -1;
    }

    private static void waitFor(long timeoutMs, java.util.function.BooleanSupplier c) throws Exception {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            if (c.getAsBoolean()) return;
            Thread.sleep(50);
        }
        fail("timed out");
    }

    @Test
    void aStaleCommitAfterFailoverIsRejectedAndCannotSkipAnotherConsumersRange() throws Exception {
        for (int i = 0; i < 3; i++) { brokers[i] = new BrokerServer(config(i)); brokers[i].startAsync(); }
        waitFor(15_000, () -> leader() >= 0);
        waitFor(5_000, () -> true);

        try (DRMQProducer p = new DRMQProducer(BOOTSTRAP)) {
            p.connect();
            List<CompletableFuture<?>> sends = new ArrayList<>();
            for (int i = 0; i < 200; i++) sends.add(p.send("t", ("m" + i).getBytes(StandardCharsets.UTF_8)));
            for (var f : sends) f.get(30, TimeUnit.SECONDS);
        }
        Thread.sleep(1000);

        try (DRMQConsumer c1 = new DRMQConsumer(BOOTSTRAP, "g"); DRMQConsumer c2 = new DRMQConsumer(BOOTSTRAP, "g")) {
            for (DRMQConsumer c : List.of(c1, c2)) { c.setAutoCommit(false); c.connect(); c.subscribe("t"); }
            List<ConsumedMessage> first = c1.poll(100, 2000);
            List<ConsumedMessage> second = c2.poll(100, 2000);
            assertEquals(100, first.size());
            assertEquals(100, second.size());
            long c2End = second.get(second.size() - 1).offset() + 1;
            assertTrue(c2End > 100, "premise: c2 holds the range after c1's");

            int oldLeader = leader();
            brokers[oldLeader].shutdown();
            brokers[oldLeader] = null;
            waitFor(20_000, () -> leader() >= 0);
            int newLeader = leader();

            // c2 commits first, to the new leader, which never granted its lease.
            IOException rejected = assertThrows(IOException.class, () -> c2.commit("t", c2End));
            assertTrue(rejected.getMessage().contains("LEASE_LOST"), "was: " + rejected.getMessage());
            assertEquals(-1, brokers[newLeader].getOffsetManager().fetch("g", "t"),
                    "the stale commit must not have moved the group's offset (c1's range is unfinished)");

            // Nothing was skipped: the group continues from the beginning.
            List<ConsumedMessage> again = c1.poll(100, 5000);
            assertFalse(again.isEmpty());
            assertEquals(0, again.get(0).offset(), "messages 0.. must be redelivered, not skipped");
        }
    }
}
