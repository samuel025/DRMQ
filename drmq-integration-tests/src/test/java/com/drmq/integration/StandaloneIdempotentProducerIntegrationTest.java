package com.drmq.integration;

import com.drmq.broker.BrokerServer;
import com.drmq.client.DRMQProducer;
import com.drmq.protocol.StoredMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StandaloneIdempotentProducerIntegrationTest {

    private static final int PORT = 19093;
    private static final String DROP_ACK = "drmq.test.dropProduceAckProbability";

    @TempDir
    Path tempDir;

    private BrokerServer broker;

    @BeforeEach
    void setUp() throws Exception {
        System.setProperty(DROP_ACK, "0.1");
        broker = new BrokerServer(PORT, 5, tempDir.toString());
        broker.startAsync();
        Thread.sleep(300);
    }

    @AfterEach
    void tearDown() {
        System.clearProperty(DROP_ACK);
        if (broker != null) broker.shutdown();
    }

    private List<String> payloads(String topic) {
        List<String> out = new ArrayList<>();
        for (StoredMessage m : broker.getMessageStore().getMessages(topic, 0, 100_000)) {
            out.add(m.getPayload().toStringUtf8());
        }
        return out;
    }

    private void sendAll(DRMQProducer producer, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            producer.send("plain", ("m-" + i).getBytes()).get(60, TimeUnit.SECONDS);
            producer.sendAtomic(Map.of("left", ("l-" + i).getBytes(), "right", ("r-" + i).getBytes())).get(60, TimeUnit.SECONDS);
        }
    }

    @Test
    void retriesAfterLostAcknowledgementsDoNotDuplicateMessages() throws Exception {
        int count = 150;
        try (DRMQProducer producer = new DRMQProducer("localhost", PORT)) {
            producer.connect();
            sendAll(producer, count);
        }
        for (String topic : List.of("plain", "left", "right")) {
            List<String> stored = payloads(topic);
            assertEquals(count, stored.size(), topic + " stored a different number of messages than were sent");
            assertEquals(count, new HashSet<>(stored).size(), topic + " holds duplicates");
        }
    }

    @Test
    void withoutIdempotenceTheSameRunDuplicatesMessages() throws Exception {
        int count = 150;
        try (DRMQProducer producer = new DRMQProducer("localhost", PORT)) {
            producer.setIdempotent(false);
            producer.connect();
            sendAll(producer, count);
        }
        Set<String> distinct = new HashSet<>(payloads("plain"));
        assertEquals(count, distinct.size());
        assertTrue(payloads("plain").size() > count, "expected the lost acknowledgements to cause duplicates");
    }
}
