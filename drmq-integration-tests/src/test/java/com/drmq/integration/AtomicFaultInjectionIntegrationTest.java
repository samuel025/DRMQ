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

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The atomic multi-topic counterpart of {@link FaultInjectionIntegrationTest}: producers send atomic requests (one
 * message to each of two topics) while brokers are repeatedly stopped and restarted. Checks that
 * <ul>
 *   <li>every acknowledged request is stored in both topics (no loss);</li>
 *   <li>a request is in both topics or in neither, acknowledged or not (atomicity);</li>
 *   <li>no request is stored twice, though the client resent it after dropped connections (idempotence);</li>
 *   <li>all three brokers end up holding the same logs.</li>
 * </ul>
 */
class AtomicFaultInjectionIntegrationTest {

    @TempDir
    Path tempDir;

    private static final int[] PORTS = {19980, 19981, 19982};
    private static final String BOOTSTRAP = "localhost:19980,localhost:19981,localhost:19982";
    private static final String TOPIC_A = "atomic-a";
    private static final String TOPIC_B = "atomic-b";
    private static final int PRODUCERS = 3;
    private static final int ROUNDS = Integer.getInteger("faultInjection.rounds", 4);
    private static final long SEED = Long.getLong("faultInjection.seed", System.nanoTime());

    private final BrokerServer[] brokers = new BrokerServer[3];

    private BrokerConfig config(int i) {
        List<PeerAddress> peers = new ArrayList<>();
        for (int j = 0; j < 3; j++) {
            if (j != i) peers.add(new PeerAddress("b" + (j + 1), "localhost", PORTS[j]));
        }
        return new BrokerConfig("b" + (i + 1), PORTS[i], tempDir.resolve("data-" + i).toString(), peers);
    }

    private void start(int i) throws Exception {
        brokers[i] = new BrokerServer(config(i));
        brokers[i].startAsync();
    }

    @AfterEach
    void stop() {
        System.clearProperty("drmq.test.dropProduceAckProbability");
        for (BrokerServer b : brokers) if (b != null) b.shutdown();
    }

    private int leader() {
        for (int i = 0; i < 3; i++) {
            if (brokers[i] != null && brokers[i].getRaftNode() != null && brokers[i].getRaftNode().isLeader()) return i;
        }
        return -1;
    }

    private static void waitFor(String what, long timeoutMs, java.util.function.BooleanSupplier c) throws Exception {
        long end = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < end) {
            if (c.getAsBoolean()) return;
            Thread.sleep(50);
        }
        fail("timed out waiting for " + what);
    }

    /** Reads a whole topic from one broker, in log order, as payload strings. */
    private static List<String> readAll(int port, String topic) throws Exception {
        List<String> out = new ArrayList<>();
        try (DRMQConsumer c = new DRMQConsumer("localhost", port)) {
            c.setGroupMode(false);
            c.connect();
            c.subscribe(topic, 0L);
            long idleSince = System.nanoTime();
            while (System.nanoTime() - idleSince < 4_000_000_000L) {
                List<ConsumedMessage> msgs = c.poll(5000, 300);
                if (!msgs.isEmpty()) idleSince = System.nanoTime();
                for (ConsumedMessage m : msgs) out.add(new String(m.payload(), StandardCharsets.UTF_8));
            }
        }
        return out;
    }

    @Test
    void acknowledgedAtomicRequestsSurviveRepeatedBrokerCrashesWithoutDuplicates() throws Exception {
        System.out.println("ATOMIC-FAULT-INJECTION seed=" + SEED + " rounds=" + ROUNDS + " (rerun with -DfaultInjection.seed=" + SEED + ")");
        Random random = new Random(SEED);
        // On top of the crashes, brokers sometimes handle a write and then drop the connection without answering, so
        // the client resends something the cluster already stored. Without idempotence that is a duplicate.
        System.setProperty("drmq.test.dropProduceAckProbability", "0.002");
        for (int i = 0; i < 3; i++) start(i);
        waitFor("a leader", 20_000, () -> leader() >= 0);
        Thread.sleep(1500);

        AtomicBoolean producing = new AtomicBoolean(true);
        Set<String> acked = ConcurrentHashMap.newKeySet();
        AtomicLong attempted = new AtomicLong();
        ExecutorService pool = Executors.newFixedThreadPool(PRODUCERS);
        List<Future<?>> producerTasks = new ArrayList<>();
        for (int p = 0; p < PRODUCERS; p++) {
            final int id = p;
            producerTasks.add(pool.submit(() -> {
                try (DRMQProducer producer = new DRMQProducer(BOOTSTRAP)) {
                    producer.connect();
                    long seq = 0;
                    Deque<Map.Entry<String, CompletableFuture<?>>> window = new ArrayDeque<>();
                    while (producing.get()) {
                        String payload = "p" + id + "-" + (seq++);
                        attempted.incrementAndGet();
                        byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
                        window.add(Map.entry(payload, producer.sendAtomic(Map.of(TOPIC_A, bytes, TOPIC_B, bytes))));
                        if (window.size() >= 32) settle(window, acked);
                        Thread.sleep(2);
                    }
                    settle(window, acked);
                } catch (Exception e) {
                    System.out.println("ATOMIC-FAULT-INJECTION producer " + id + " stopped: " + e);
                }
                return null;
            }));
        }

        for (int round = 0; round < ROUNDS; round++) {
            Thread.sleep(1500 + random.nextInt(1500));
            int victim = (random.nextBoolean() && leader() >= 0) ? leader() : random.nextInt(3);
            String role = victim == leader() ? "leader" : "follower";
            System.out.println("ATOMIC-FAULT-INJECTION round " + (round + 1) + ": stopping b" + (victim + 1) + " (" + role + "), acked so far " + acked.size());
            brokers[victim].shutdown();
            brokers[victim] = null;
            waitFor("a leader among the survivors", 30_000, () -> leader() >= 0);
            Thread.sleep(1000 + random.nextInt(1500));
            start(victim);
            Thread.sleep(1500);
        }

        producing.set(false);
        for (Future<?> f : producerTasks) f.get(90, TimeUnit.SECONDS);
        pool.shutdown();
        waitFor("a leader", 30_000, () -> leader() >= 0);
        Thread.sleep(5000);

        List<String> a0 = readAll(PORTS[0], TOPIC_A), a1 = readAll(PORTS[1], TOPIC_A), a2 = readAll(PORTS[2], TOPIC_A);
        List<String> b0 = readAll(PORTS[0], TOPIC_B), b1 = readAll(PORTS[1], TOPIC_B), b2 = readAll(PORTS[2], TOPIC_B);

        Set<String> inA = new HashSet<>(a0), inB = new HashSet<>(b0);
        Set<String> missingA = new TreeSet<>(acked), missingB = new TreeSet<>(acked);
        missingA.removeAll(inA);
        missingB.removeAll(inB);
        Set<String> onlyInA = new TreeSet<>(inA), onlyInB = new TreeSet<>(inB);
        onlyInA.removeAll(inB);
        onlyInB.removeAll(inA);
        System.out.println("ATOMIC-FAULT-INJECTION result: attempted=" + attempted + " acked=" + acked.size()
                + " topicA=" + a0.size() + " (distinct " + inA.size() + ") topicB=" + b0.size() + " (distinct " + inB.size() + ")"
                + " missingA=" + missingA.size() + " missingB=" + missingB.size()
                + " onlyInA=" + onlyInA.size() + " onlyInB=" + onlyInB.size());

        assertTrue(acked.size() > 100, "the producers made too little progress to prove anything: " + acked.size());
        assertTrue(missingA.isEmpty() && missingB.isEmpty(), "acknowledged requests were lost: " + first(missingA) + " / " + first(missingB));
        assertTrue(onlyInA.isEmpty() && onlyInB.isEmpty(), "a request reached one topic but not the other: " + first(onlyInA) + " / " + first(onlyInB));
        assertEquals(inA.size(), a0.size(), "requests were stored twice in " + TOPIC_A);
        assertEquals(inB.size(), b0.size(), "requests were stored twice in " + TOPIC_B);
        assertEquals(a0, a1, "b1 and b2 hold different logs for " + TOPIC_A);
        assertEquals(a0, a2, "b1 and b3 hold different logs for " + TOPIC_A);
        assertEquals(b0, b1, "b1 and b2 hold different logs for " + TOPIC_B);
        assertEquals(b0, b2, "b1 and b3 hold different logs for " + TOPIC_B);
    }

    private static void settle(Deque<Map.Entry<String, CompletableFuture<?>>> window, Set<String> acked) {
        while (!window.isEmpty()) {
            var e = window.poll();
            try {
                e.getValue().get(60, TimeUnit.SECONDS);
                acked.add(e.getKey());
            } catch (Exception failed) {
                // not acknowledged: it may be in both topics or neither, and the test checks exactly that
            }
        }
    }

    private static List<String> first(Set<String> s) {
        return s.stream().limit(10).toList();
    }
}
