package com.drmq.broker.persistence;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TopicNameValidationTest {

    @Test
    void acceptsOrdinaryNames() {
        for (String ok : new String[] {"orders", "a.b-c_d", "T1", "dlq.group.orders", "..x", "x.."}) {
            assertTrue(LogManager.isValidTopicName(ok), ok);
        }
    }

    @Test
    void rejectsEverythingTheStorageLayerCannotHandle() {
        String[] bad = {null, "", ".", "..", "raft", "__consumer_offsets", "a b", "a/b", "../x",
                "orders.old", ".snapshot-tmp", ".snapshot-activate", "x".repeat(LogManager.MAX_TOPIC_NAME_LENGTH + 1)};
        for (String name : bad) {
            assertFalse(LogManager.isValidTopicName(name), String.valueOf(name));
            assertThrows(IllegalArgumentException.class, () -> LogManager.validateTopicName(name));
        }
    }
}
