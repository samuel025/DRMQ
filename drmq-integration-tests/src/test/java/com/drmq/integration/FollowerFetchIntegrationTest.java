package com.drmq.integration;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.BrokerServer;
import com.drmq.client.DRMQConsumer;
import com.drmq.client.DRMQProducer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Group consumers that take their lease from the leader but fetch the message bytes from followers.
 */
class FollowerFetchIntegrationTest {

    @TempDir
    Path tempDir;

    private static final int PORT_1 = 19930;
    private static final int PORT_2 = 19931;
    private static final int PORT_3 = 19932;

    private BrokerServer[] brokers = new BrokerServer[3];

    private BrokerConfig config(int index) {
        int[] ports = {PORT_1, PORT_2, PORT_3};
        List<PeerAddress> peers = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            if (i != index) peers.add(new PeerAddress("b" + (i + 1), "localhost", ports[i]));
        }
        return new BrokerConfig("b" + (index + 1), ports[index], tempDir.resolve("data-" + index).toString(), peers);
    }

    private void startCluster() throws Exception {
        for (int i = 0; i < 3; i++) {
            brokers[i] = new BrokerServer(config(i));
            brokers[i].startAsync();
        }
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            int leaders = 0;
            for (BrokerServer b : brokers) {
                if (b.getRaftNode() != null && b.getRaftNode().isLeader()) leaders++;
            }
            if (leaders == 1) return;
            Thread.sleep(50);
        }
        fail("no single leader elected");
    }

    @AfterEach
    void stopCluster() {
        for (BrokerServer b : brokers) {
            if (b != null) b.shutdown();
        }
    }

    private static final String BOOTSTRAP =
            "localhost:" + PORT_1 + ",localhost:" + PORT_2 + ",localhost:" + PORT_3;

    private void produceInterleaved(int count) throws Exception {
        try (DRMQProducer producer = new DRMQProducer(BOOTSTRAP)) {
            producer.connect();
            List<java.util.concurrent.CompletableFuture<?>> futures = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                futures.add(producer.send("orders", ("order-" + i).getBytes(StandardCharsets.UTF_8)));
                if (i % 2 == 0) { // other topics share the global offset counter, so "orders" has gaps
                    futures.add(producer.send("noise", ("n-" + i).getBytes(StandardCharsets.UTF_8)));
                }
            }
            for (var f : futures) f.get(30, TimeUnit.SECONDS);
        }
        // Let every node apply everything, so the followers can serve the whole range.
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            boolean all = true;
            for (BrokerServer b : brokers) {
                all &= b.getMessageStore().getMessageCount("orders") == count;
            }
            if (all) return;
            Thread.sleep(50);
        }
        fail("followers did not catch up");
    }

    /** Runs the consumers until the topic is drained; returns every payload they received. */
    private List<String> drain(List<DRMQConsumer> consumers, int expected) throws Exception {
        List<String> received = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger total = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(consumers.size());
        List<Future<?>> futures = new ArrayList<>();
        for (DRMQConsumer consumer : consumers) {
            futures.add(pool.submit(() -> {
                long deadline = System.currentTimeMillis() + 30_000;
                while (total.get() < expected && System.currentTimeMillis() < deadline) {
                    for (var msg : consumer.poll(50, 200)) {
                        received.add(msg.payloadAsString());
                        total.incrementAndGet();
                    }
                }
                return null;
            }));
        }
        for (Future<?> f : futures) f.get(45, TimeUnit.SECONDS);
        pool.shutdownNow();
        return received;
    }

    private DRMQConsumer consumer(String bootstrap, boolean fromFollowers) throws Exception {
        DRMQConsumer c = new DRMQConsumer(bootstrap, "order-processors");
        c.setAutoCommit(true);
        c.setFetchFromFollowers(fromFollowers);
        c.connect();
        c.subscribe("orders");
        return c;
    }

    @Test
    void groupConsumersFetchFromFollowersAndStillGetEveryMessageExactlyOnce() throws Exception {
        startCluster();
        int total = 3_000;
        produceInterleaved(total);

        List<DRMQConsumer> consumers = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            consumers.add(consumer(BOOTSTRAP, i < 3)); // three fetch from followers, one the normal way
        }
        try {
            List<String> received = drain(consumers, total);

            assertEquals(total, received.size(), "every message is delivered");
            Set<String> distinct = new HashSet<>(received);
            assertEquals(total, distinct.size(), "no message is delivered twice");

            long fromFollowers = 0;
            long fromLeader = 0;
            for (int i = 0; i < 3; i++) {
                fromFollowers += consumers.get(i).getMessagesFromFollowers();
                fromLeader += consumers.get(i).getMessagesFromLeaderFallback();
            }
            assertTrue(fromFollowers > 0, "some bytes must have been served by followers");
            assertTrue(fromFollowers > fromLeader,
                    "followers should serve most of the bytes (followers=" + fromFollowers + ", leader fallback=" + fromLeader + ")");
            assertEquals(0, consumers.get(3).getMessagesFromFollowers(), "the normal consumer never uses followers");
        } finally {
            for (DRMQConsumer c : consumers) c.close();
        }
    }

    @Test
    void anUnreachableFollowerFallsBackToTheLeaderWithoutLosingMessages() throws Exception {
        startCluster();
        int total = 500;
        produceInterleaved(total);

        BrokerServer leader = null;
        for (BrokerServer b : brokers) {
            if (b.getRaftNode().isLeader()) leader = b;
        }
        // The only other "nodes" the consumer knows about do not exist.
        String bootstrap = "localhost:" + leader.getPort() + ",localhost:1,localhost:2";

        DRMQConsumer c = consumer(bootstrap, true);
        try {
            List<String> received = drain(List.of(c), total);
            assertEquals(total, received.size());
            assertEquals(total, new HashSet<>(received).size());
            assertEquals(0, c.getMessagesFromFollowers());
            assertEquals(total, c.getMessagesFromLeaderFallback(), "everything came from the leader");
        } finally {
            c.close();
        }
    }

    @Test
    void consumingWhileProducingStaysExactlyOnceEvenWhenFollowersLagBehindTheLeader() throws Exception {
        startCluster();
        int total = 4_000;

        List<DRMQConsumer> consumers = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            consumers.add(consumer(BOOTSTRAP, true));
        }
        ExecutorService producerPool = Executors.newSingleThreadExecutor();
        try {
            // Producing continuously means a lease is often granted for messages a follower has not applied yet.
            Future<?> producing = producerPool.submit(() -> {
                try (DRMQProducer producer = new DRMQProducer(BOOTSTRAP)) {
                    producer.connect();
                    List<java.util.concurrent.CompletableFuture<?>> sends = new ArrayList<>();
                    for (int i = 0; i < total; i++) {
                        sends.add(producer.send("orders", ("order-" + i).getBytes(StandardCharsets.UTF_8)));
                        if (i % 2 == 0) sends.add(producer.send("noise", ("n-" + i).getBytes(StandardCharsets.UTF_8)));
                        if (i % 200 == 0) Thread.sleep(5);
                    }
                    for (var f : sends) f.get(30, TimeUnit.SECONDS);
                }
                return null;
            });

            List<String> received = drain(consumers, total);
            producing.get(30, TimeUnit.SECONDS);

            assertEquals(total, received.size(), "every message is delivered");
            assertEquals(total, new HashSet<>(received).size(), "no message is delivered twice");
            long fromFollowers = 0;
            for (DRMQConsumer c : consumers) fromFollowers += c.getMessagesFromFollowers();
            assertTrue(fromFollowers > 0, "followers served some of the bytes");
        } finally {
            producerPool.shutdownNow();
            for (DRMQConsumer c : consumers) c.close();
        }
    }
}
