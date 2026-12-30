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
 * Read-process-write under faults. Producers fill an input topic while a consumer group reads it and writes one output
 * per input with {@code sendDerived}, numbered by the input offset. Brokers are crashed in turn, and the consumer
 * sometimes "crashes" after writing the output but before committing, so the same input is delivered and processed
 * again. Checks that every acknowledged input has its output, and that no output is stored twice however often its
 * input was processed.
 */
class PipelineFaultInjectionIntegrationTest {

    @TempDir
    Path tempDir;

    private static final int[] PORTS = {19970, 19971, 19972};
    private static final String BOOTSTRAP = "localhost:19970,localhost:19971,localhost:19972";
    private static final String IN = "pipe-in";
    private static final String OUT = "pipe-out";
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
    void everyInputHasExactlyOneOutputAcrossCrashesAndReprocessing() throws Exception {
        System.out.println("PIPELINE-FAULT-INJECTION seed=" + SEED + " rounds=" + ROUNDS + " (rerun with -DfaultInjection.seed=" + SEED + ")");
        Random random = new Random(SEED);
        for (int i = 0; i < 3; i++) start(i);
        waitFor("a leader", 20_000, () -> leader() >= 0);
        Thread.sleep(1500);

        AtomicBoolean producing = new AtomicBoolean(true);
        Set<String> acked = ConcurrentHashMap.newKeySet();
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
                        window.add(Map.entry(payload, producer.send(IN, payload.getBytes(StandardCharsets.UTF_8), null)));
                        if (window.size() >= 32) settle(window, acked);
                        Thread.sleep(2);
                    }
                    settle(window, acked);
                } catch (Exception e) {
                    System.out.println("PIPELINE-FAULT-INJECTION producer " + id + " stopped: " + e);
                }
                return null;
            }));
        }

        // The pipeline: read an input, write its output numbered by the input offset, then commit. One in fifty
        // times it "crashes" before the commit, so the lease expires and the input is delivered and processed again.
        AtomicBoolean consuming = new AtomicBoolean(true);
        Set<Long> processedOffsets = ConcurrentHashMap.newKeySet();
        AtomicLong processings = new AtomicLong();
        Future<?> pipeline = pool.submit(() -> {
            Random r = new Random(SEED + 1);
            try (DRMQConsumer consumer = new DRMQConsumer(BOOTSTRAP, "pipe-group");
                 DRMQProducer out = new DRMQProducer(BOOTSTRAP)) {
                consumer.setAutoCommit(false);
                consumer.connect();
                consumer.subscribe(IN);
                out.connect();
                while (consuming.get()) {
                    try {
                        List<ConsumedMessage> msgs = consumer.poll(100, 300);
                        List<CompletableFuture<?>> writes = new ArrayList<>();
                        for (ConsumedMessage m : msgs) {
                            processings.incrementAndGet();
                            processedOffsets.add(m.offset());
                            writes.add(DERIVED
                                    ? out.sendDerived(OUT, m.payload(), null, "pipe-group:" + IN, m.offset())
                                    : out.send(OUT, m.payload(), null));
                        }
                        for (CompletableFuture<?> w : writes) w.get(60, TimeUnit.SECONDS);
                        if (!msgs.isEmpty() && r.nextInt(50) != 0) {
                            try {
                                consumer.commit(IN, msgs.get(msgs.size() - 1).offset() + 1);
                            } catch (java.io.IOException e) { /* lease lost or failover: delivered again */ }
                        }
                    } catch (java.io.IOException | ExecutionException | TimeoutException e) {
                        Thread.sleep(100);
                    }
                }
            } catch (Exception e) {
                System.out.println("PIPELINE-FAULT-INJECTION pipeline stopped: " + e);
            }
            return null;
        });

        for (int round = 0; round < ROUNDS; round++) {
            Thread.sleep(1500 + random.nextInt(1500));
            int victim = (random.nextBoolean() && leader() >= 0) ? leader() : random.nextInt(3);
            String role = victim == leader() ? "leader" : "follower";
            System.out.println("PIPELINE-FAULT-INJECTION round " + (round + 1) + ": stopping b" + (victim + 1) + " (" + role + ")");
            brokers[victim].shutdown();
            brokers[victim] = null;
            waitFor("a leader among the survivors", 30_000, () -> leader() >= 0);
            Thread.sleep(1000 + random.nextInt(1500));
            start(victim);
            Thread.sleep(1500);
        }

        producing.set(false);
        for (Future<?> f : producerTasks) f.get(90, TimeUnit.SECONDS);
        waitFor("a leader", 30_000, () -> leader() >= 0);

        // Let the pipeline drain the input, including whatever it has to take again after a lease expires (30 s).
        long deadline = System.currentTimeMillis() + 120_000;
        List<String> output = List.of();
        while (System.currentTimeMillis() < deadline) {
            Thread.sleep(5000);
            output = readAll(PORTS[leader()], OUT);
            if (new HashSet<>(output).containsAll(acked) && processings.get() > processedOffsets.size()) break;
        }
        consuming.set(false);
        pipeline.get(60, TimeUnit.SECONDS);
        pool.shutdown();
        Thread.sleep(3000);

        List<String> out0 = readAll(PORTS[0], OUT), out1 = readAll(PORTS[1], OUT), out2 = readAll(PORTS[2], OUT);
        Set<String> distinct = new HashSet<>(out0);
        Set<String> missing = new TreeSet<>(acked);
        missing.removeAll(distinct);
        long reprocessed = processings.get() - processedOffsets.size();
        System.out.println("PIPELINE-FAULT-INJECTION result: inputsAcked=" + acked.size() + " inputsProcessed=" + processedOffsets.size()
                + " processings=" + processings + " (reprocessed " + reprocessed + ") outputs=" + out0.size()
                + " (distinct " + distinct.size() + ") missing=" + missing.size());

        assertTrue(acked.size() > 100, "the producers made too little progress to prove anything: " + acked.size());
        assertTrue(missing.isEmpty(), "an input has no output: " + first(missing));
        assertEquals(distinct.size(), out0.size(), "an input produced more than one output (" + reprocessed + " inputs were processed again)");
        assertEquals(out0, out1, "b1 and b2 hold different output logs");
        assertEquals(out0, out2, "b1 and b3 hold different output logs");
    }

    private static final boolean DERIVED = !Boolean.getBoolean("pipeline.plainSend");

    private static void settle(Deque<Map.Entry<String, CompletableFuture<?>>> window, Set<String> acked) {
        while (!window.isEmpty()) {
            var e = window.poll();
            try {
                e.getValue().get(60, TimeUnit.SECONDS);
                acked.add(e.getKey());
            } catch (Exception failed) {
                // not acknowledged
            }
        }
    }

    private static List<String> first(Set<String> s) {
        return s.stream().limit(10).toList();
    }
}
