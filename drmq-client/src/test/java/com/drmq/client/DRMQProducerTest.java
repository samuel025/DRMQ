package com.drmq.client;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Constructor;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class DRMQProducerTest {

    private DRMQProducer producer;

    @BeforeEach
    void setUp() {
        // Initialize producer with host/port (without opening socket immediately)
        producer = new DRMQProducer("localhost", 19092);
    }

    @AfterEach
    void tearDown() {
        if (producer != null) {
            producer.close();
        }
    }

    @Test
    void testBootstrapServerParsing() {
        DRMQProducer multiServerProducer = new DRMQProducer("127.0.0.1:9092,127.0.0.1:9093");
        assertNotNull(multiServerProducer);
        multiServerProducer.close();
    }

    @Test
    void testInvalidBootstrapServersThrows() {
        assertThrows(IllegalArgumentException.class, () -> new DRMQProducer("   "));
    }

    @Test
    void testSetBatchSizeAndLinger() {
        producer.setBatchSizeBytes(512 * 1024);
        producer.setLingerMs(10);
        // Configuration setters executed successfully
    }

    @Test
    void testSendOverlyLargePayloadFails() {
        byte[] largePayload = new byte[11 * 1024 * 1024]; // 11MB exceeds 10MB limit
        CompletableFuture<DRMQProducer.SendResult> future = producer.send("test-topic", largePayload);
        assertTrue(future.isCompletedExceptionally(), "Payload over 10MB should fail exceptionally");
        ExecutionException ex = assertThrows(ExecutionException.class, future::get);
        assertTrue(ex.getCause() instanceof IllegalArgumentException);
    }

    @Test
    void testAccumulatorOverflowBackpressure() throws Exception {
        // Pause background sender threads by setting running = false via reflection
        java.lang.reflect.Field runningField = DRMQProducer.class.getDeclaredField("running");
        runningField.setAccessible(true);
        runningField.set(producer, false);

        // Wait for the atomic sender thread to exit. While it is alive it keeps taking items off the
        // queue, which can open a slot between the fill loop and sendAtomic() below and make the
        // overflow assertion flaky. The queue is empty, so the loop ends on its own.
        java.lang.reflect.Field senderField = DRMQProducer.class.getDeclaredField("atomicSenderThread");
        senderField.setAccessible(true);
        Thread atomicSender = (Thread) senderField.get(producer);
        atomicSender.interrupt();
        atomicSender.join(5000);
        assertFalse(atomicSender.isAlive(), "atomic sender thread should have stopped");

        // Fill atomicAccumulator queue to capacity (10,000) using typed PendingAtomicMessage objects
        java.lang.reflect.Field field = DRMQProducer.class.getDeclaredField("atomicAccumulator");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        java.util.concurrent.BlockingQueue<Object> queue = (java.util.concurrent.BlockingQueue<Object>) field.get(producer);

        Class<?> pmClass = Class.forName("com.drmq.client.DRMQProducer$PendingAtomicMessage");
        Constructor<?> ctor = pmClass.getDeclaredConstructor(Map.class, CompletableFuture.class);
        ctor.setAccessible(true);
        Object dummyMsg = ctor.newInstance(Map.of("t1", new byte[0], "t2", new byte[0]), new CompletableFuture<>());

        while (queue.offer(dummyMsg)) {
            // Fill until remaining capacity is 0
        }

        CompletableFuture<Map<String, Long>> future = producer.sendAtomic(Map.of(
            "t1", "v1".getBytes(StandardCharsets.UTF_8),
            "t2", "v2".getBytes(StandardCharsets.UTF_8)
        ));
        assertTrue(future.isCompletedExceptionally(), "Should fail immediately when atomic accumulator is full");
        ExecutionException ex = assertThrows(ExecutionException.class, future::get);
        assertTrue(ex.getCause() instanceof IllegalStateException);
        assertTrue(ex.getCause().getMessage().contains("Atomic accumulator is full"));
    }

    @Test
    void testSendAtomicRequiresAtLeastTwoTopics() {
        Map<String, byte[]> singleTopicMap = Map.of(
            "t1", "v1".getBytes(StandardCharsets.UTF_8)
        );
        CompletableFuture<Map<String, Long>> future = producer.sendAtomic(singleTopicMap);
        assertTrue(future.isCompletedExceptionally(), "Should fail when less than 2 topics provided");
        ExecutionException ex = assertThrows(ExecutionException.class, future::get);
        assertTrue(ex.getCause() instanceof IllegalArgumentException);
    }

    @SuppressWarnings("unchecked")
    private <T> T field(String name) throws Exception {
        var f = DRMQProducer.class.getDeclaredField(name);
        f.setAccessible(true);
        return (T) f.get(producer);
    }

    @Test
    void messagesPutBackByTheSenderAreNeverDroppedWhenTheAccumulatorIsFull() throws Exception {
        java.util.concurrent.BlockingQueue<Object> accumulator = field("accumulator");

        // Stop the background sender so only this test touches the accumulator.
        Thread sender = field("senderThread");
        sender.interrupt();
        sender.join(5000);
        assertFalse(sender.isAlive());

        // Three messages the sender has taken out and needs to hand back...
        var held = new java.util.ArrayList<Object>();
        for (int i = 0; i < 3; i++) {
            producer.send("t", new byte[] {1});
        }
        accumulator.drainTo(held);
        assertEquals(3, held.size());

        // ...while callers have meanwhile filled the accumulator to capacity.
        int capacity = accumulator.remainingCapacity();
        for (int i = 0; i < capacity; i++) {
            producer.send("t", new byte[] {2});
        }
        assertEquals(0, accumulator.remainingCapacity());

        var requeue = DRMQProducer.class.getDeclaredMethod("requeueFromIndex", java.util.List.class, int.class);
        requeue.setAccessible(true);
        requeue.invoke(producer, held, 0);

        int carried = 0;
        try {
            java.util.Collection<?> carryOver = field("carryOver");
            carried = carryOver.size();
        } catch (NoSuchFieldException ignored) {
            // an implementation without a carry-over buffer has nowhere else to put them
        }
        assertEquals(capacity + 3, accumulator.size() + carried,
                "messages were dropped, leaving their futures pending forever");
    }
}
