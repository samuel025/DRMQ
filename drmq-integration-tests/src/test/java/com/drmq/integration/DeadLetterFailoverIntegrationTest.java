package com.drmq.integration;

import com.drmq.broker.BrokerConfig;
import com.drmq.broker.BrokerConfig.PeerAddress;
import com.drmq.broker.BrokerServer;
import com.drmq.client.DRMQConsumer;
import com.drmq.client.DRMQConsumer.ConsumedMessage;
import com.drmq.client.DRMQProducer;
import com.drmq.protocol.StoredMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeadLetterFailoverIntegrationTest {

    private static final int[] PORTS = {19940, 19941, 19942};
    private static final String TOPIC = "jobs";
    private static final String GROUP = "workers";
    private static final String DLQ = "dlq." + GROUP + "." + TOPIC;

    @TempDir
    Path tempDir;

    private final BrokerServer[] brokers = new BrokerServer[3];

    private String bootstrap() {
        return "localhost:" + PORTS[0] + ",localhost:" + PORTS[1] + ",localhost:" + PORTS[2];
    }

    private void start(int i) throws Exception {
        List<PeerAddress> peers = new ArrayList<>();
        for (int j = 0; j < 3; j++) if (j != i) peers.add(new PeerAddress("b" + (j + 1), "localhost", PORTS[j]));
        brokers[i] = new BrokerServer(new BrokerConfig("b" + (i + 1), PORTS[i], tempDir.resolve("data-" + i).toString(), peers));
        brokers[i].startAsync();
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

    private int awaitLeader() throws Exception {
        long end = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < end) {
            int l = leader();
            if (l >= 0) return l;
            Thread.sleep(100);
        }
        throw new AssertionError("no leader");
    }

    private ConsumedMessage next(DRMQConsumer consumer) throws Exception {
        long end = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < end) {
            List<ConsumedMessage> got = consumer.poll(1, 1000);
            if (!got.isEmpty()) return got.get(0);
        }
        throw new AssertionError("no message");
    }

    @Test
    void aMessageIsDeadLetteredOnceEvenWhenTheLeaderChangesBetweenItsDeliveries() throws Exception {
        for (int i = 0; i < 3; i++) start(i);
        int firstLeader = awaitLeader();
        Thread.sleep(1500);

        try (DRMQProducer producer = new DRMQProducer(bootstrap())) {
            producer.connect();
            producer.send(TOPIC, "poison".getBytes()).get();
            producer.send(TOPIC, "fine".getBytes()).get();
        }

        try (DRMQConsumer consumer = new DRMQConsumer(bootstrap(), GROUP)) {
            consumer.connect();
            consumer.subscribe(TOPIC);
            for (int attempt = 1; attempt <= 3; attempt++) {
                ConsumedMessage m = next(consumer);
                assertEquals(0, m.offset());
                assertFalse(consumer.nack(TOPIC, 0));
            }
        }

        long end = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < end) {
            boolean everywhere = true;
            for (BrokerServer b : brokers) {
                everywhere &= Integer.valueOf(3).equals(b.getRaftNode().getDeliveryCounts(GROUP, TOPIC).get(0L));
            }
            if (everywhere) break;
            Thread.sleep(100);
        }
        for (BrokerServer b : brokers) {
            assertEquals(3, b.getRaftNode().getDeliveryCounts(GROUP, TOPIC).get(0L), "every broker must know the count");
        }

        brokers[firstLeader].shutdown();
        brokers[firstLeader] = null;
        int secondLeader = awaitLeader();
        assertTrue(secondLeader != firstLeader);

        String survivors = "localhost:" + PORTS[secondLeader];
        try (DRMQConsumer consumer = new DRMQConsumer(survivors, GROUP)) {
            consumer.connect();
            consumer.subscribe(TOPIC);
            assertEquals(0, next(consumer).offset());
            assertFalse(consumer.nack(TOPIC, 0), "the fourth delivery is not yet the last");
            assertEquals(0, next(consumer).offset());
            assertTrue(consumer.nack(TOPIC, 0), "the fifth delivery must reach the dead-letter queue: the count carried over");
        }

        List<StoredMessage> dlq = new ArrayList<>();
        end = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < end && dlq.isEmpty()) {
            dlq = brokers[secondLeader].getMessageStore().getMessages(DLQ, 0, 10);
            Thread.sleep(100);
        }
        assertEquals(1, dlq.size());
        assertEquals("poison", dlq.get(0).getPayload().toStringUtf8());

        try (DRMQConsumer consumer = new DRMQConsumer(survivors, GROUP)) {
            consumer.connect();
            consumer.subscribe(TOPIC);
            ConsumedMessage after = next(consumer);
            assertEquals(1, after.offset(), "the dead-lettered message must not be delivered again");
        }
        assertEquals(1, brokers[secondLeader].getMessageStore().getMessages(DLQ, 0, 10).size());
    }
}
