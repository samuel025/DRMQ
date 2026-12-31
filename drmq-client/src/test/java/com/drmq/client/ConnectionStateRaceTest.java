package com.drmq.client;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertNull;

class ConnectionStateRaceTest {

    @Test
    void checkingTheConnectionWhileAnotherThreadClosesItNeverThrows() throws Exception {
        DRMQProducer producer = new DRMQProducer("localhost:1");
        Field socketField = DRMQProducer.class.getDeclaredField("socket");
        Field connectedField = DRMQProducer.class.getDeclaredField("connected");
        Method isConnectedInternal = DRMQProducer.class.getDeclaredMethod("isConnectedInternal");
        socketField.setAccessible(true);
        connectedField.setAccessible(true);
        isConnectedInternal.setAccessible(true);

        Socket open = new Socket();
        connectedField.set(producer, true);
        AtomicBoolean stop = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread closer = new Thread(() -> {
            try {
                while (!stop.get()) {
                    socketField.set(producer, open);
                    socketField.set(producer, null);
                }
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        });
        closer.start();

        long end = System.nanoTime() + 3_000_000_000L;
        try {
            while (System.nanoTime() < end && failure.get() == null) {
                try {
                    isConnectedInternal.invoke(producer);
                    producer.isConnected();
                } catch (java.lang.reflect.InvocationTargetException e) {
                    failure.compareAndSet(null, e.getCause());
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            }
        } finally {
            stop.set(true);
            closer.join();
            open.close();
        }

        assertNull(failure.get(), "checking the connection state threw: " + failure.get());
    }
}
