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
 * Keeps producers and a consumer group running while brokers are repeatedly stopped and restarted, then checks the
 * guarantees the system claims:
 * <ul>
 *   <li>every acknowledged message is stored (no loss);</li>
 *   <li>all three brokers end up holding exactly the same log (replica agreement);</li>
 *   <li>the consumer group delivers every acknowledged message at least once.</li>
 * </ul>
 * Failures are crashes of one broker at a time (the leader half the time), so a majority is always available.
 */
class FaultInjectionIntegrationTest {

    @TempDir
    Path tempDir;

    private static final int[] PORTS = {19990, 19991, 19992};
    private static final String BOOTSTRAP = "localhost:19990,localhost:19991,localhost:19992";
    private static final String TOPIC = "chaos";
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

    /** Reads the whole topic from one broker, in log order, as payload strings. */
    private static List<String> readAll(int port, long expectedAtLeast) throws Exception {
        List<String> out = new ArrayList<>();
        try (DRMQConsumer c = new DRMQConsumer("localhost", port)) {
            c.setGroupMode(false);
            c.connect();
            c.subscribe(TOPIC, 0L);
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
    void acknowledgedMessagesSurviveRepeatedBrokerCrashes() throws Exception {
        System.out.println("FAULT-INJECTION seed=" + SEED + " rounds=" + ROUNDS + " (rerun with -DfaultInjection.seed=" + SEED + ")");
        Random random = new Random(SEED);
        System.setProperty("drmq.test.dropProduceAckProbability", "0.002");
        for (int i = 0; i < 3; i++) start(i);
        waitFor("a leader", 20_000, () -> leader() >= 0);
        Thread.sleep(1500);

        AtomicBoolean producing = new AtomicBoolean(true);
        Set<String> acked = ConcurrentHashMap.newKeySet();
        AtomicLong attempted = new AtomicLong();
        ExecutorService pool = Executors.newFixedThreadPool(PRODUCERS + 1);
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
                        window.add(Map.entry(payload, producer.send(TOPIC, payload.getBytes(StandardCharsets.UTF_8))));
                        if (window.size() >= 64) settle(window, acked);
                        Thread.sleep(1);
                    }
                    settle(window, acked);
                } catch (Exception e) {
                    System.out.println("FAULT-INJECTION producer " + id + " stopped: " + e);
                }
                return null;
            }));
        }

        // Group consumer: processes and commits, recording everything it is handed.
        Set<String> delivered = ConcurrentHashMap.newKeySet();
        AtomicBoolean consuming = new AtomicBoolean(true);
        Future<?> consumerTask = pool.submit(() -> {
            try (DRMQConsumer consumer = new DRMQConsumer(BOOTSTRAP, "chaos-group")) {
                consumer.setAutoCommit(false);
                consumer.connect();
                consumer.subscribe(TOPIC);
                while (consuming.get()) {
                    try {
                        List<ConsumedMessage> msgs = consumer.poll(200, 300);
                        for (ConsumedMessage m : msgs) delivered.add(new String(m.payload(), StandardCharsets.UTF_8));
                        if (!msgs.isEmpty()) {
                            try {
                                consumer.commit(TOPIC, msgs.get(msgs.size() - 1).offset() + 1);
                            } catch (java.io.IOException e) { /* lease lost or failover: the messages will be redelivered */ }
                        }
                    } catch (java.io.IOException e) {
                        Thread.sleep(100);
                    }
                }
            } catch (Exception e) {
                System.out.println("FAULT-INJECTION consumer stopped: " + e);
            }
            return null;
        });

        // Chaos: crash one broker at a time (the leader about half the time), bring it back, repeat.
        for (int round = 0; round < ROUNDS; round++) {
            Thread.sleep(1500 + random.nextInt(1500));
            int victim = (random.nextBoolean() && leader() >= 0) ? leader() : random.nextInt(3);
            String role = victim == leader() ? "leader" : "follower";
            System.out.println("FAULT-INJECTION round " + (round + 1) + ": stopping b" + (victim + 1) + " (" + role + "), acked so far " + acked.size());
            brokers[victim].shutdown();
            brokers[victim] = null;
            waitFor("a leader among the survivors", 30_000, () -> leader() >= 0);
            Thread.sleep(1000 + random.nextInt(1500));
            start(victim);
            Thread.sleep(1500);
        }

        // Quiesce: stop producing, let the cluster settle, then check.
        producing.set(false);
        for (Future<?> f : producerTasks) {
            try {
                f.get(60, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                dumpThreads("a producer did not finish 60 s after being told to stop; acked=" + acked.size()
                        + " attempted=" + attempted + " leader=b" + (leader() + 1));
                throw e;
            }
        }
        waitFor("a leader", 30_000, () -> leader() >= 0);
        Thread.sleep(5000);

        List<String> perBroker0 = readAll(PORTS[0], acked.size());
        List<String> perBroker1 = readAll(PORTS[1], acked.size());
        List<String> perBroker2 = readAll(PORTS[2], acked.size());
        consuming.set(false);
        consumerTask.get(30, TimeUnit.SECONDS);
        pool.shutdown();

        Set<String> stored = new HashSet<>(perBroker0);
        Set<String> missing = new TreeSet<>(acked);
        missing.removeAll(stored);
        Set<String> notDelivered = new TreeSet<>(acked);
        notDelivered.removeAll(delivered);
        System.out.println("FAULT-INJECTION result: attempted=" + attempted + " acked=" + acked.size()
                + " stored=" + perBroker0.size() + " (distinct " + stored.size() + ")"
                + " groupDelivered=" + delivered.size()
                + " missing=" + missing.size() + " notDelivered=" + notDelivered.size());

        java.util.Map<String, java.util.TreeSet<Integer>> byProducer = new java.util.TreeMap<>();
        for (String m : missing) { String[] parts = m.split("-"); byProducer.computeIfAbsent(parts[0], k -> new java.util.TreeSet<>()).add(Integer.parseInt(parts[1])); }
        byProducer.forEach((k, v) -> System.out.println("FAULT-INJECTION missing " + k + ": count=" + v.size() + " min=" + v.first() + " max=" + v.last()));
        assertTrue(acked.size() > 200, "the producers made too little progress to prove anything: " + acked.size());
        assertTrue(missing.isEmpty(), "acknowledged messages were lost: " + first(missing));
        assertEquals(stored.size(), perBroker0.size(), "retries were stored twice: " + (perBroker0.size() - stored.size()) + " duplicates");
        assertEquals(perBroker0, perBroker1, "b1 and b2 hold different logs");
        assertEquals(perBroker0, perBroker2, "b1 and b3 hold different logs");
        assertTrue(notDelivered.isEmpty(), "the consumer group never delivered acknowledged messages: " + first(notDelivered));
    }

    private static void dumpThreads(String why) {
        System.out.println("FAULT-INJECTION THREAD DUMP: " + why);
        var bean = java.lang.management.ManagementFactory.getThreadMXBean();
        for (var info : bean.dumpAllThreads(true, true)) {
            String name = info.getThreadName();
            if (!(name.startsWith("raft-") || name.startsWith("drmq-") || name.startsWith("main") || name.contains("pool"))) continue;
            System.out.println("  \"" + name + "\" " + info.getThreadState()
                    + (info.getLockName() != null ? " waiting on " + info.getLockName() + " owned by " + info.getLockOwnerName() : ""));
            var frames = info.getStackTrace();
            for (int i = 0; i < Math.min(frames.length, 14); i++) System.out.println("      at " + frames[i]);
            for (var m : info.getLockedMonitors()) System.out.println("      holds monitor " + m);
            for (var l : info.getLockedSynchronizers()) System.out.println("      holds " + l);
        }
    }

    private static void settle(Deque<Map.Entry<String, CompletableFuture<?>>> window, Set<String> acked) {
        while (!window.isEmpty()) {
            var e = window.poll();
            try {
                e.getValue().get(60, TimeUnit.SECONDS);
                acked.add(e.getKey());
            } catch (Exception failed) {
                // not acknowledged: it may or may not be in the log, and the test does not claim either
            }
        }
    }

    private static List<String> first(Set<String> s) {
        return s.stream().limit(10).toList();
    }
}
