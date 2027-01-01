package com.drmq.integration;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.BrokerServer;
import com.drmq.client.DRMQProducer;
import com.drmq.protocol.StoredMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A follower that is stopped while the leader writes far past the compaction threshold can only catch up through a
 * snapshot (the leader no longer has the log entries it missed).
 */
class LaggingFollowerSnapshotIntegrationTest {

    @TempDir
    Path tempDir;

    private static final int[] PORTS = {19950, 19951, 19952};
    private static final String BOOTSTRAP = "localhost:19950,localhost:19951,localhost:19952";
    private static final long COMPACT_THRESHOLD = 5;

    private final BrokerServer[] brokers = new BrokerServer[3];

    private BrokerConfig config(int i) {
        List<PeerAddress> peers = new ArrayList<>();
        for (int j = 0; j < 3; j++) {
            if (j != i) peers.add(new PeerAddress("b" + (j + 1), "localhost", PORTS[j]));
        }
        return new BrokerConfig("b" + (i + 1), PORTS[i], tempDir.resolve("data-" + i).toString(), peers,
                false, 9100 + i, "/metrics", 64 * 1024L, 7L * 24 * 60 * 60 * 1000, COMPACT_THRESHOLD,
                5, "dlq.", false, true, null, null, null);
    }

    @AfterEach
    void stopCluster() {
        for (BrokerServer b : brokers) {
            if (b != null) b.shutdown();
        }
    }

    private static void waitFor(String what, long timeoutMs, BooleanSupplier condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(50);
        }
        fail("timed out waiting for " + what);
    }

    private void startAll() throws Exception {
        for (int i = 0; i < 3; i++) {
            brokers[i] = new BrokerServer(config(i));
            brokers[i].startAsync();
        }
        waitFor("a single leader", 15_000, () -> leaders() == 1);
    }

    private int leaders() {
        int n = 0;
        for (BrokerServer b : brokers) {
            if (b != null && b.getRaftNode() != null && b.getRaftNode().isLeader()) n++;
        }
        return n;
    }

    private int leaderIndex() {
        for (int i = 0; i < 3; i++) {
            if (brokers[i] != null && brokers[i].getRaftNode() != null && brokers[i].getRaftNode().isLeader()) return i;
        }
        return -1;
    }

    private int someFollower() {
        int leader = leaderIndex();
        return leader == 0 ? 1 : 0;
    }

    private void produce(int count, String topic, String prefix) throws Exception {
        try (DRMQProducer producer = new DRMQProducer(BOOTSTRAP)) {
            producer.connect();
            List<CompletableFuture<?>> sends = new ArrayList<>();
            byte[] pad = new byte[300];
            for (int i = 0; i < count; i++) {
                byte[] payload = (prefix + i + ":" + new String(pad, StandardCharsets.ISO_8859_1)).getBytes(StandardCharsets.ISO_8859_1);
                sends.add(producer.send(topic, payload));
                if (sends.size() == 8) {
                    for (var f : sends) f.get(30, TimeUnit.SECONDS);
                    sends.clear();
                }
            }
            for (var f : sends) f.get(30, TimeUnit.SECONDS);
        }
    }

    private int count(int broker, String topic) {
        return brokers[broker].getMessageStore().getMessageCount(topic);
    }

    private List<String> payloads(int broker, String topic) {
        return brokers[broker].getMessageStore().getMessages(topic, 0, 100_000).stream()
                .map(m -> m.getPayload().toStringUtf8()).collect(Collectors.toList());
    }

    private void assertSameData(int a, int b, String... topics) {
        for (String topic : topics) {
            assertEquals(payloads(a, topic), payloads(b, topic), "topic " + topic + " differs between nodes");
        }
    }

    /** Stops a follower, writes far past the compaction threshold, and returns the follower's applied index. */
    private long stopFollowerAndWriteAhead(int follower, int messages) throws Exception {
        waitFor("follower caught up", 15_000, () -> count(follower, "orders") == count(leaderIndex(), "orders"));
        long followerApplied = brokers[follower].getRaftNode().getLastApplied();
        brokers[follower].shutdown();
        brokers[follower] = null;

        produce(messages, "orders", "o");
        produce(messages / 2, "audit", "a");
        int leader = leaderIndex();
        waitFor("the leader to trim its log past the follower", 30_000,
                () -> brokers[leader].getRaftNode().getRaftLog().getStartIndex() > followerApplied + 1);
        return followerApplied;
    }

    @Test
    void aFollowerThatFellFarBehindCatchesUpThroughASnapshot() throws Exception {
        startAll();
        produce(20, "orders", "warm");
        int follower = someFollower();
        long followerApplied = stopFollowerAndWriteAhead(follower, 1_500);
        int leader = leaderIndex();

        brokers[follower] = new BrokerServer(config(follower));
        brokers[follower].startAsync();

        waitFor("the follower to catch up", 60_000, () ->
                count(follower, "orders") == count(leader, "orders") && count(follower, "audit") == count(leader, "audit"));

        waitFor("the follower to record the snapshot boundary", 15_000,
                () -> brokers[follower].getRaftNode().getRaftLog().getStartIndex() > followerApplied + 1);
        assertSameData(leader, follower, "orders", "audit");

        // Normal replication resumes after the install.
        produce(100, "orders", "after");
        waitFor("replication after the snapshot", 30_000, () -> count(follower, "orders") == count(leader, "orders"));
        assertSameData(leader, follower, "orders");
    }

    @Test
    void aFollowerThatCaughtUpThroughASnapshotStillRecognisesProducerResends() throws Exception {
        final long derivedId = -7165562714835557733L;
        startAll();
        produce(20, "orders", "warm");
        int follower = someFollower();
        waitFor("follower caught up", 15_000, () -> count(follower, "orders") == count(leaderIndex(), "orders"));
        long followerApplied = brokers[follower].getRaftNode().getLastApplied();
        brokers[follower].shutdown();
        brokers[follower] = null;

        try (DRMQProducer producer = new DRMQProducer(BOOTSTRAP)) {
            producer.connect();
            for (int i = 0; i < 5; i++) {
                producer.sendDerived("stamped", ("d" + i).getBytes(StandardCharsets.UTF_8), null, "billing:orders", 100 + i)
                        .get(30, TimeUnit.SECONDS);
            }
        }
        try (com.drmq.client.DRMQConsumer consumer = new com.drmq.client.DRMQConsumer(BOOTSTRAP, "workers")) {
            consumer.connect();
            consumer.subscribe("stamped");
            for (int attempt = 0; attempt < 2; attempt++) {
                long end = System.currentTimeMillis() + 20_000;
                boolean got = false;
                while (!got && System.currentTimeMillis() < end) got = !consumer.poll(1, 1000).isEmpty();
                assertTrue(got);
                assertFalse(consumer.nack("stamped", 0));
            }
        }
        produce(1_500, "orders", "o");
        int leader = leaderIndex();
        waitFor("the leader to trim its log past the follower", 30_000,
                () -> brokers[leader].getRaftNode().getRaftLog().getStartIndex() > followerApplied + 1);
        assertEquals(2, brokers[leader].getRaftNode().getDeliveryCounts("workers", "stamped").get(0L), "premise: the leader counted the nacks");
        assertTrue(brokers[leader].getRaftNode().hasProducer(derivedId, "stamped"), "premise: the leader recorded the stamps");

        brokers[follower] = new BrokerServer(config(follower));
        brokers[follower].startAsync();
        waitFor("the follower to catch up", 60_000, () -> count(follower, "stamped") == 5 && count(follower, "orders") == count(leader, "orders"));
        waitFor("the follower to record the snapshot boundary", 15_000,
                () -> brokers[follower].getRaftNode().getRaftLog().getStartIndex() > followerApplied + 1);

        for (int i = 0; i < 5; i++) {
            final long seq = 100 + i + 1;
            assertTrue(brokers[follower].getRaftNode().hasStoredSequence(derivedId, "stamped", seq),
                    "the follower must know the stamp for input " + (100 + i));
        }
        assertEquals(2, brokers[follower].getRaftNode().getDeliveryCounts("workers", "stamped").get(0L),
                "the follower must know how often the message was delivered");
    }

    @Test
    void writesThatArriveWhileTheSnapshotIsBeingSentAreNotLost() throws Exception {
        startAll();
        produce(20, "orders", "warm");
        int follower = someFollower();
        stopFollowerAndWriteAhead(follower, 1_500);
        int leader = leaderIndex();

        brokers[follower] = new BrokerServer(config(follower));
        brokers[follower].startAsync();
        produce(800, "orders", "during");   // the snapshot is being sent while these are written

        waitFor("the follower to catch up", 60_000, () ->
                count(follower, "orders") == count(leader, "orders") && count(follower, "audit") == count(leader, "audit"));
        assertSameData(leader, follower, "orders", "audit");
    }

    @Test
    void aPartialDownloadLeftByACrashDoesNotDamageTheFollowersOwnData() throws Exception {
        startAll();
        produce(300, "orders", "warm");
        int follower = someFollower();
        long followerApplied = stopFollowerAndWriteAhead(follower, 1_500);
        int leader = leaderIndex();

        // The follower had started receiving a snapshot when it crashed: a few bytes of one segment are staged.
        Path topicDir = tempDir.resolve("data-" + follower).resolve("orders");
        Path ownSegment;
        try (Stream<Path> files = Files.list(topicDir)) {
            ownSegment = files.filter(p -> p.toString().endsWith(".log")).sorted().findFirst().orElseThrow();
        }
        long sizeBefore = Files.size(ownSegment);
        assertTrue(sizeBefore > 1_000, "premise: the follower has real data in its segment");
        Path staged = tempDir.resolve("data-" + follower).resolve(".snapshot-tmp").resolve("orders")
                .resolve(ownSegment.getFileName().toString());
        Files.createDirectories(staged.getParent());
        Files.write(staged, new byte[100]);

        // Restart: BrokerServer's constructor is where staged snapshots used to be activated.
        brokers[follower] = new BrokerServer(config(follower));
        assertEquals(sizeBefore, Files.size(ownSegment),
                "the follower's own segment must not be replaced by a partial download");
        assertFalse(Files.exists(tempDir.resolve("data-" + follower).resolve(".snapshot-tmp")),
                "the partial download is discarded");

        brokers[follower].startAsync();
        waitFor("the follower to catch up", 60_000, () -> count(follower, "orders") == count(leader, "orders"));
        waitFor("the follower to record the snapshot boundary", 15_000,
                () -> brokers[follower].getRaftNode().getRaftLog().getStartIndex() > followerApplied + 1);
        assertSameData(leader, follower, "orders", "audit");
    }
}
