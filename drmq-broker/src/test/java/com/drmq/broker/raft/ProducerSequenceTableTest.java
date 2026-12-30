package com.drmq.broker.raft;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;

import static org.junit.jupiter.api.Assertions.*;

class ProducerSequenceTableTest {

    @Test
    void whatWasSavedIsRestoredExactly() throws Exception {
        ProducerSequenceTable t = new ProducerSequenceTable(1000);
        t.recordApplied(-42, "orders", 1, 100, 5);
        t.recordApplied(-42, "orders", 2, 101, 5);
        t.recordApplied(-42, "orders", 7, 5_000_000_000L, 9); // a jump in both
        t.recordApplied(99, "other", 1, 0, 6);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        t.writeTo(bytes);
        ProducerSequenceTable restored = new ProducerSequenceTable(1000);
        restored.readFrom(new ByteArrayInputStream(bytes.toByteArray()));

        assertEquals(100, restored.offsetOf(-42, "orders", 1));
        assertEquals(101, restored.offsetOf(-42, "orders", 2));
        assertEquals(5_000_000_000L, restored.offsetOf(-42, "orders", 7));
        assertEquals(0, restored.offsetOf(99, "other", 1));
        assertEquals(-1, restored.offsetOf(-42, "orders", 3), "a sequence that was never stored stays unknown");
        assertEquals(-1, restored.offsetOf(-42, "other", 1), "the topic is part of the key");
        assertEquals(2, restored.size());
    }

    @Test
    void onlyTheNewestSequencesOfAProducerAreSaved() throws Exception {
        ProducerSequenceTable t = new ProducerSequenceTable(1000);
        int n = ProducerSequenceTable.PERSISTED_WINDOW + 500;
        for (int i = 1; i <= n; i++) t.recordApplied(1, "t", i, i, i);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        t.writeTo(bytes);
        ProducerSequenceTable restored = new ProducerSequenceTable(1000);
        restored.readFrom(new ByteArrayInputStream(bytes.toByteArray()));
        assertEquals(n, restored.offsetOf(1, "t", n));
        assertEquals(-1, restored.offsetOf(1, "t", 1), "the oldest are dropped from the file");
    }

    @Test
    void aGarbageFileIsRejectedNotMisread() {
        ProducerSequenceTable t = new ProducerSequenceTable(10);
        assertThrows(java.io.IOException.class, () -> t.readFrom(new ByteArrayInputStream(new byte[] {1, 2, 3, 4, 5, 6, 7, 8})));
    }
}
