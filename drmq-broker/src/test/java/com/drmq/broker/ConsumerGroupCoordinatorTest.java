package com.drmq.broker;

import com.drmq.broker.persistence.LogManager;
import com.drmq.protocol.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ConsumerGroupCoordinatorTest {

    @TempDir
    Path tempDir;

    private LogManager logManager;
    private MessageStore messageStore;
    private OffsetManager offsetManager;
    private ConsumerGroupCoordinator coordinator;

    private static final String GROUP = "test-group";
    private static final String TOPIC = "test-topic";

    @BeforeEach
    void setUp() throws IOException {
        logManager = new LogManager(tempDir.toString());
        messageStore = new MessageStore(logManager, new BrokerConfig(9092, tempDir.toString()));
        offsetManager = new OffsetManager(tempDir.toString());
        // Use a very short lease timeout (100ms) so expiry tests don't need long sleeps
        coordinator = new ConsumerGroupCoordinator(messageStore, offsetManager, 100);
    }

    @AfterEach
    void tearDown() throws IOException {
        if (coordinator != null) coordinator.close();
        if (offsetManager != null) offsetManager.close();
        if (logManager != null) logManager.close();
    }

    private void produceMessages(int count) {
        for (int i = 0; i < count; i++) {
            messageStore.append(TOPIC, ("msg-" + i).getBytes(), null, System.currentTimeMillis(), -1L);
        }
    }


    @Test
    void expiredLeaseRewindsDispatchOffset() throws Exception {
        produceMessages(5);

        // Consumer A acquires messages 0-4
        List<StoredMessage> batch = coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 5, 0);
        assertEquals(5, batch.size());
        assertEquals(1, coordinator.getActiveLeasesCount());

        // Wait for the lease to expire (100ms timeout)
        Thread.sleep(150);

        // Trigger expiry manually (deterministic, no scheduler dependency)
        coordinator.expireLeases();

        assertEquals(0, coordinator.getActiveLeasesCount());

        // Consumer B should now receive the same messages that A failed to commit
        List<StoredMessage> redelivered = coordinator.acquireMessages(GROUP, TOPIC, "consumer-B", 5, 0);
        assertEquals(5, redelivered.size());
        assertEquals(0, redelivered.get(0).getOffset());
        assertEquals(4, redelivered.get(4).getOffset());
    }

    @Test
    void committedLeaseDoesNotGetRedelivered() throws Exception {
        produceMessages(3);

        List<StoredMessage> batch = coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 3, 0);
        assertEquals(3, batch.size());

        // Commit before the lease expires
        coordinator.commitOffset(GROUP, TOPIC, "consumer-A", 3);

        // Wait past the lease timeout
        Thread.sleep(150);
        coordinator.expireLeases();

        // No active leases and nothing to re-deliver
        assertEquals(0, coordinator.getActiveLeasesCount());

        // Next consumer should get nothing (no new messages produced)
        List<StoredMessage> next = coordinator.acquireMessages(GROUP, TOPIC, "consumer-B", 10, 0);
        assertTrue(next.isEmpty());
    }


    @Test
    void outOfOrderCommitsCoalesceCorrectly() {
        produceMessages(10);

        // Consumer A gets offsets [0, 5)
        List<StoredMessage> batchA = coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 5, 0);
        assertEquals(5, batchA.size());
        assertEquals(0, batchA.get(0).getOffset());

        // Consumer B gets offsets [5, 10)
        List<StoredMessage> batchB = coordinator.acquireMessages(GROUP, TOPIC, "consumer-B", 5, 0);
        assertEquals(5, batchB.size());
        assertEquals(5, batchB.get(0).getOffset());

        // B commits FIRST (out of order). Committed offset should NOT advance past 0
        // because there's a gap: A's [0,5) is still uncommitted.
        // offsetManager.fetch() returns -1 since no offset has been persisted yet
        // (the coordinator only persists when advanceCommittedOffset actually advances).
        coordinator.commitOffset(GROUP, TOPIC, "consumer-B", 10);
        assertEquals(-1, offsetManager.fetch(GROUP, TOPIC),
                "Committed offset must not advance past the gap left by consumer-A");

        // Now A commits. The committed offset should jump all the way to 10
        // (ranges [0,5) and [5,10) merge contiguously from committedOffset=0).
        coordinator.commitOffset(GROUP, TOPIC, "consumer-A", 5);
        assertEquals(10, offsetManager.fetch(GROUP, TOPIC),
                "After both ranges are committed, offset should advance to 10");
    }

    @Test
    void singleConsumerCommitAdvancesImmediately() {
        produceMessages(3);

        List<StoredMessage> batch = coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 3, 0);
        assertEquals(3, batch.size());

        coordinator.commitOffset(GROUP, TOPIC, "consumer-A", 3);
        assertEquals(3, offsetManager.fetch(GROUP, TOPIC));
    }


    @Test
    void concurrentAcquireReturnsEmptyOnContention() {
        produceMessages(5);

        // Consumer A acquires offsets [0, 5) — advances dispatchOffset to 5
        List<StoredMessage> batchA = coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 5, 0);
        assertEquals(5, batchA.size());

        // Consumer B tries to acquire — no new messages exist past offset 5
        List<StoredMessage> batchB = coordinator.acquireMessages(GROUP, TOPIC, "consumer-B", 5, 0);
        assertTrue(batchB.isEmpty(),
                "Consumer B should get nothing because A already took all available messages");
    }


    @Test
    void commitAfterLeaseExpiryDoesNotCrash() throws Exception {
        produceMessages(3);

        coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 3, 0);

        // Let the lease expire
        Thread.sleep(150);
        coordinator.expireLeases();

        // Consumer A tries to commit after its lease was already reaped.
        // This should not throw and should not corrupt state.
        assertDoesNotThrow(() ->
                coordinator.commitOffset(GROUP, TOPIC, "consumer-A", 3));

        // The lease was already removed by the reaper, so commitOffset finds
        // lease == null and does NOT record a CommittedRange.
        // Therefore advanceCommittedOffset has nothing to merge and
        // offsetManager is never written to. This is correct behavior:
        // the expired lease was already rewound for re-delivery.
        long committed = offsetManager.fetch(GROUP, TOPIC);
        assertEquals(-1, committed,
                "No offset should be persisted when commit arrives after lease expiry");
    }

    // =========================================================================
    // 5. Commit with no active state (group never coordinated)
    // =========================================================================

    @Test
    void aCommitForALeaseThisCoordinatorNeverGrantedIsRejectedNotAppliedBlindly() {
        // Never called acquireMessages: no lease exists (e.g. a new leader after a failover).
        var result = coordinator.commitOffset("unknown-group", TOPIC, "consumer-X", 42);

        var ex = assertThrows(java.util.concurrent.CompletionException.class, result::join);
        assertTrue(ex.getCause() instanceof ConsumerGroupCoordinator.LeaseLostException);
        assertTrue(ex.getCause().getMessage().startsWith("LEASE_LOST"));
        assertEquals(-1, offsetManager.fetch("unknown-group", TOPIC),
                "an unverifiable commit must not move the group's offset");
    }

    // =========================================================================
    // 6. isGroupActive correctness
    // =========================================================================

    @Test
    void isGroupActiveReturnsFalseBeforeFirstAcquire() {
        assertFalse(coordinator.isGroupActive(GROUP, TOPIC));
    }

    @Test
    void isGroupActiveReturnsTrueAfterAcquire() {
        produceMessages(1);
        coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 1, 0);
        assertTrue(coordinator.isGroupActive(GROUP, TOPIC));
    }

    @Test
    void isGroupActiveReturnsFalseAfterAllLeasesExpire() throws Exception {
        produceMessages(1);
        coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 1, 0);

        Thread.sleep(150);
        coordinator.expireLeases();

        assertFalse(coordinator.isGroupActive(GROUP, TOPIC),
                "Group should not be active after all members' leases expire");
    }

    // =========================================================================
    // 7. Offset bootstrap from OffsetManager
    // =========================================================================

    @Test
    void newGroupStartsFromPersistedOffset() {
        produceMessages(10);

        // Simulate a prior session that committed offset 5
        offsetManager.commit(GROUP, TOPIC, 5);

        // New coordinator bootstraps from persisted offset
        List<StoredMessage> batch = coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 10, 0);

        // Should start from offset 5, not 0
        assertFalse(batch.isEmpty());
        assertEquals(5, batch.get(0).getOffset());
    }

    @Test
    void newGroupWithNoCommittedOffsetStartsFromZero() {
        produceMessages(3);

        // No prior commits — OffsetManager.fetch() returns -1
        assertEquals(-1, offsetManager.fetch(GROUP, TOPIC));

        List<StoredMessage> batch = coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 10, 0);
        assertEquals(3, batch.size());
        assertEquals(0, batch.get(0).getOffset());
    }

    // =========================================================================
    // 8. Multiple leases and partial expiry
    // =========================================================================

    @Test
    void onlyExpiredLeasesAreRewound() throws Exception {
        produceMessages(10);

        // Consumer A gets [0, 5)
        List<StoredMessage> batchA = coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 5, 0);
        assertEquals(5, batchA.size());

        // Wait almost until expiry, then consumer B gets [5, 10)
        Thread.sleep(60);
        List<StoredMessage> batchB = coordinator.acquireMessages(GROUP, TOPIC, "consumer-B", 5, 0);
        assertEquals(5, batchB.size());

        // Wait so A's lease expires (~100ms total for A) but B's hasn't (~60ms for B)
        Thread.sleep(60);
        coordinator.expireLeases();

        // A's lease should be gone, B's should still be active
        assertEquals(1, coordinator.getActiveLeasesCount());

        // Dispatch offset should rewind to A's range start (0), not B's
        // Next acquire should get offsets starting from 0
        List<StoredMessage> redelivered = coordinator.acquireMessages(GROUP, TOPIC, "consumer-C", 5, 0);
        assertEquals(5, redelivered.size());
        assertEquals(0, redelivered.get(0).getOffset());
    }

    // =========================================================================
    // 9. Consumer count tracking
    // =========================================================================

    @Test
    void consumerCountTracksActiveMembers() throws Exception {
        produceMessages(10);

        assertEquals(0, coordinator.getConsumerCount(GROUP, TOPIC));

        coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 3, 0);
        assertEquals(1, coordinator.getConsumerCount(GROUP, TOPIC));

        coordinator.acquireMessages(GROUP, TOPIC, "consumer-B", 3, 0);
        assertEquals(2, coordinator.getConsumerCount(GROUP, TOPIC));

        // Expire all leases — members are removed
        Thread.sleep(150);
        coordinator.expireLeases();
        assertEquals(0, coordinator.getConsumerCount(GROUP, TOPIC));
    }

    @Test
    void commitRemovesConsumerFromMembers() {
        produceMessages(6);

        coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 3, 0);
        coordinator.acquireMessages(GROUP, TOPIC, "consumer-B", 3, 0);
        assertEquals(2, coordinator.getConsumerCount(GROUP, TOPIC));

        // A commits — should be removed from members
        coordinator.commitOffset(GROUP, TOPIC, "consumer-A", 3);
        assertEquals(1, coordinator.getConsumerCount(GROUP, TOPIC));

        // B commits — members is now empty
        coordinator.commitOffset(GROUP, TOPIC, "consumer-B", 6);
        assertEquals(0, coordinator.getConsumerCount(GROUP, TOPIC));

        // isGroupActive should also reflect this
        assertFalse(coordinator.isGroupActive(GROUP, TOPIC),
                "Group should not be active after all consumers commit");
    }

    // =========================================================================
    // 10. Disjoint delivery (no duplicates across consumers)
    // =========================================================================

    @Test
    void twoConsumersGetDisjointOffsets() {
        produceMessages(20);

        Set<Long> allOffsets = new HashSet<>();
        int totalMessages = 0;

        List<StoredMessage> a = coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 10, 0);
        for (StoredMessage m : a) assertTrue(allOffsets.add(m.getOffset()), "Duplicate offset: " + m.getOffset());
        totalMessages += a.size();

        List<StoredMessage> b = coordinator.acquireMessages(GROUP, TOPIC, "consumer-B", 10, 0);
        for (StoredMessage m : b) assertTrue(allOffsets.add(m.getOffset()), "Duplicate offset: " + m.getOffset());
        totalMessages += b.size();

        assertEquals(20, totalMessages);
        assertEquals(20, allOffsets.size());
    }

    @Test
    void dlqTopicNameIsAlwaysAValidTopicEvenForUnusualGroupNames() {
        for (String group : new String[] {"my group", "team/a", "grp\u00e9", "a b/c"}) {
            String name = coordinator.getDlqTopicName(group, "orders");
            assertTrue(com.drmq.broker.persistence.LogManager.isValidTopicName(name), name);
        }
    }

    @Test
    void partialCommitKeepsTheRemainderLeasedInsteadOfLeavingAHole() {
        produceMessages(10);
        assertEquals(10, coordinator.acquireMessages(GROUP, TOPIC, "A", 10, 0).size());

        coordinator.commitOffset(GROUP, TOPIC, "A", 1).join(); // per-message commit of message 0
        assertEquals(1, offsetManager.fetch(GROUP, TOPIC));

        coordinator.commitOffset(GROUP, TOPIC, "A", 10).join(); // then the last one
        assertEquals(10, offsetManager.fetch(GROUP, TOPIC),
                "committed offset stalled: the rest of the lease was dropped on the first commit");
    }

    @Test
    void commitBeyondTheLeaseIsClampedAndDoesNotFreezeTheGroup() {
        produceMessages(10);
        coordinator.acquireMessages(GROUP, TOPIC, "A", 10, 0);

        org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(java.time.Duration.ofSeconds(2),
                () -> coordinator.commitOffset(GROUP, TOPIC, "A", Long.MAX_VALUE / 2).join());
        assertEquals(10, offsetManager.fetch(GROUP, TOPIC), "a client may only commit what it was leased");
    }

    @Test
    void rangeRewoundByTheReaperDuringALongPollIsNotSkipped() throws Exception {
        produceMessages(10);
        assertEquals(10, coordinator.acquireMessages(GROUP, TOPIC, "B", 10, 0).size()); // B holds [0,10)

        // A long-polls at offset 10 (nothing there yet)
        var poll = java.util.concurrent.CompletableFuture.supplyAsync(
                () -> coordinator.acquireMessages(GROUP, TOPIC, "A", 10, 5000));
        Thread.sleep(300);
        coordinator.expireLeases(); // B's lease (100ms) expires and dispatchOffset rewinds to 0
        produceMessages(1);         // offset 10 appears, waking A with a now-stale range
        List<StoredMessage> fromA = poll.get(5, java.util.concurrent.TimeUnit.SECONDS);

        // Either A (woken up, redelivery goes before fresh messages) or C picks up the expired range;
        // what matters is that [0,10) is handed out again, before offset 10, exactly once.
        List<StoredMessage> all = new java.util.ArrayList<>(fromA);
        all.addAll(coordinator.acquireMessages(GROUP, TOPIC, "C", 10, 0));
        assertFalse(all.isEmpty());
        assertEquals(0, all.get(0).getOffset(), "the expired range [0,10) was skipped");
        for (long offset = 0; offset < 10; offset++) {
            final long o = offset;
            assertEquals(1, all.stream().filter(m -> m.getOffset() == o).count(),
                    "offset " + o + " should be redelivered exactly once");
        }
    }

    @Test
    void regainingLeadershipInANewTermReseedsFromTheReplicatedCommittedOffset() throws Exception {
        var raft = new com.drmq.broker.raft.RaftNode("n1", 9092, List.of(), messageStore, offsetManager, tempDir);
        setField(raft, "state", com.drmq.broker.raft.RaftState.LEADER);
        setField(raft, "currentTerm", 1L);
        try (var c = new ConsumerGroupCoordinator(messageStore, offsetManager, raft, 60_000)) {
            produceMessages(10);
            assertEquals(5, c.acquireMessages(GROUP, TOPIC, "A", 5, 0).size()); // dispatch is now at 5

            // Meanwhile another leader (term 2) handed out and committed offsets up to 8; this node applied it.
            offsetManager.commit(GROUP, TOPIC, 8);
            setField(raft, "currentTerm", 2L);

            List<StoredMessage> next = c.acquireMessages(GROUP, TOPIC, "B", 10, 0);
            assertEquals(8, next.get(0).getOffset(),
                    "stale in-memory state redelivered offsets that were already committed");
        } finally {
            raft.stop();
        }
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        var f = target.getClass().getDeclaredField(name);
        f.setAccessible(true);
        f.set(target, value);
    }

    @Test
    void expiredLeaseIsRedeliveredWithoutDuplicatingRangesHeldByOthers() throws Exception {
        produceMessages(15);
        assertEquals(5, coordinator.acquireMessages(GROUP, TOPIC, "A", 5, 0).size()); // [0,5)
        Thread.sleep(150);                                                           // A's lease runs out
        assertEquals(5, coordinator.acquireMessages(GROUP, TOPIC, "B", 5, 0).size()); // [5,10), still live
        coordinator.expireLeases();                                                  // reaps A only

        List<StoredMessage> redelivered = coordinator.acquireMessages(GROUP, TOPIC, "C", 10, 0);
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L),
                redelivered.stream().map(StoredMessage::getOffset).toList(),
                "redelivery must cover only the expired lease, not B's live [5,10)");

        List<StoredMessage> fresh = coordinator.acquireMessages(GROUP, TOPIC, "D", 10, 0);
        assertEquals(10, fresh.get(0).getOffset(), "fresh dispatch should continue after the leased ranges");
    }

    @Test
    void nackOfAnOffsetTheConsumerDoesNotHoldIsIgnored() {
        produceMessages(10);
        coordinator.acquireMessages(GROUP, TOPIC, "A", 5, 0);
        coordinator.acquireMessages(GROUP, TOPIC, "B", 5, 0);

        assertFalse(coordinator.nackOffset(GROUP, TOPIC, "B", 2)); // offset 2 belongs to A
        assertEquals(2, coordinator.getActiveLeasesCount(), "a foreign nack must not disturb anyone's lease");
        assertTrue(coordinator.acquireMessages(GROUP, TOPIC, "C", 10, 0).isEmpty(),
                "nothing should have been queued for redelivery");
    }

    // =========================================================================
    // Contention: concurrent consumers must not repeat each other's disk reads
    // =========================================================================

    @Test
    void concurrentConsumersReadEachMessageFromDiskOnlyOnce() throws Exception {
        java.nio.file.Path dir = tempDir.resolve("contended");
        java.nio.file.Files.createDirectories(dir);
        LogManager slowLog = new LogManager(dir.toString());
        java.util.concurrent.atomic.AtomicLong messagesRead = new java.util.concurrent.atomic.AtomicLong();
        MessageStore countingStore = new MessageStore(slowLog, new BrokerConfig(9092, dir.toString())) {
            @Override
            public List<StoredMessage> getMessages(String topic, long fromOffset, int maxCount) {
                List<StoredMessage> result = super.getMessages(topic, fromOffset, maxCount);
                messagesRead.addAndGet(result.size());
                try {
                    Thread.sleep(10); // stand-in for disk latency; widens the window for overlapping reads
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return result;
            }
        };
        OffsetManager slowOffsets = new OffsetManager(dir.toString());
        ConsumerGroupCoordinator contended = new ConsumerGroupCoordinator(countingStore, slowOffsets, 30_000);
        try {
            int total = 600;
            for (int i = 0; i < total; i++) {
                countingStore.append(TOPIC, ("m" + i).getBytes(), null, System.currentTimeMillis(), -1L);
            }

            java.util.Set<Long> seen = java.util.concurrent.ConcurrentHashMap.newKeySet();
            java.util.concurrent.atomic.AtomicInteger received = new java.util.concurrent.atomic.AtomicInteger();
            int consumers = 6;
            java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(consumers);
            java.util.concurrent.CountDownLatch go = new java.util.concurrent.CountDownLatch(1);
            List<java.util.concurrent.Future<?>> futures = new java.util.ArrayList<>();
            for (int c = 0; c < consumers; c++) {
                final String id = "c" + c;
                futures.add(pool.submit(() -> {
                    go.await();
                    long deadline = System.currentTimeMillis() + 20_000;
                    while (received.get() < total && System.currentTimeMillis() < deadline) {
                        List<StoredMessage> batch = contended.acquireMessages(GROUP, TOPIC, id, 50, 0);
                        for (StoredMessage m : batch) {
                            assertTrue(seen.add(m.getOffset()), "offset handed out twice: " + m.getOffset());
                            received.incrementAndGet();
                        }
                        if (!batch.isEmpty()) {
                            // Commit like a real consumer; polling again without committing abandons the lease.
                            contended.commitOffset(GROUP, TOPIC, id, batch.get(batch.size() - 1).getOffset() + 1);
                        }
                    }
                    return null;
                }));
            }
            go.countDown();
            for (var f : futures) f.get(30, java.util.concurrent.TimeUnit.SECONDS);
            pool.shutdownNow();

            assertEquals(total, received.get(), "every message is delivered exactly once");
            assertEquals(total, messagesRead.get(),
                    "each message should be read from the log once; extra reads are work thrown away by consumers that lost the race");
        } finally {
            contended.close();
            slowOffsets.close();
            slowLog.close();
        }
    }

    @Test
    void longPollingConsumersWaitTogetherNotOneAfterAnother() throws Exception {
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(3);
        try {
            long start = System.nanoTime();
            var a = pool.submit(() -> coordinator.acquireMessages(GROUP, TOPIC, "a", 10, 400));
            var b = pool.submit(() -> coordinator.acquireMessages(GROUP, TOPIC, "b", 10, 400));
            var c = pool.submit(() -> coordinator.acquireMessages(GROUP, TOPIC, "c", 10, 400));
            assertTrue(a.get(5, java.util.concurrent.TimeUnit.SECONDS).isEmpty());
            assertTrue(b.get(5, java.util.concurrent.TimeUnit.SECONDS).isEmpty());
            assertTrue(c.get(5, java.util.concurrent.TimeUnit.SECONDS).isEmpty());
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            assertTrue(elapsedMs < 900, "three long polls on an empty topic should time out together, took " + elapsedMs + " ms");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void longPollingConsumerIsWokenByNewMessage() throws Exception {
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var waiting = pool.submit(() -> coordinator.acquireMessages(GROUP, TOPIC, "a", 10, 5_000));
            Thread.sleep(200);
            produceMessages(2);
            List<StoredMessage> got = waiting.get(3, java.util.concurrent.TimeUnit.SECONDS);
            assertFalse(got.isEmpty(), "the long poll should return as soon as a message arrives");
            assertEquals(0, got.get(0).getOffset());
        } finally {
            pool.shutdownNow();
        }
    }

    // =========================================================================
    // acquireRange: the lease without the bytes (fetched from any node)
    // =========================================================================

    /** Produce to TOPIC and to a second topic so TOPIC's offsets have gaps, as they do on a real broker. */
    private void produceInterleaved(int count) {
        for (int i = 0; i < count; i++) {
            messageStore.append(TOPIC, ("msg-" + i).getBytes(), null, System.currentTimeMillis(), -1L);
            if (i % 2 == 0) {
                messageStore.append("noise", ("n" + i).getBytes(), null, System.currentTimeMillis(), -1L);
            }
        }
    }

    private List<StoredMessage> fetch(ConsumerGroupCoordinator.RangeGrant g) {
        return messageStore.getMessages(TOPIC, g.from(), g.count() + 50).stream()
                .filter(m -> m.getOffset() < g.toExclusive()).toList();
    }

    @Test
    void acquireRangeGrantsARangeHoldingExactlyTheRequestedNumberOfMessages() {
        produceInterleaved(20);

        var first = coordinator.acquireRange(GROUP, TOPIC, "A", 5, 0);
        assertEquals(5, first.count());
        assertEquals(5, fetch(first).size(), "the range must contain exactly count messages of the topic");
        assertEquals(0, fetch(first).get(0).getOffset() - first.from(), "the range starts at its first message");
        assertEquals(1, coordinator.getActiveLeasesCount());

        var second = coordinator.acquireRange(GROUP, TOPIC, "B", 5, 0);
        assertEquals(first.toExclusive(), second.from(), "the next lease starts where the previous one ended");
        assertEquals(5, fetch(second).size());
    }

    @Test
    void acquireRangeAndTheNormalPathAreInterchangeable() {
        produceInterleaved(30);
        var range = coordinator.acquireRange(GROUP, TOPIC, "A", 10, 0);
        List<StoredMessage> normal = coordinator.acquireMessages(GROUP, TOPIC, "B", 10, 0);

        assertEquals(10, normal.size());
        assertEquals(range.toExclusive(), normal.get(0).getOffset(),
                "the normal path continues exactly after the range lease");
        assertEquals(fetch(range).get(9).getOffset() + 1, range.toExclusive());
    }

    @Test
    void acquireRangeOnAnEmptyTopicWaitsAndThenTimesOut() {
        long start = System.nanoTime();
        var grant = coordinator.acquireRange(GROUP, TOPIC, "A", 10, 300);
        long ms = (System.nanoTime() - start) / 1_000_000;
        assertTrue(grant.isEmpty());
        assertTrue(ms >= 250 && ms < 1500, "should long-poll for about the timeout, took " + ms + " ms");
    }

    @Test
    void acquireRangeIsWokenByNewMessages() throws Exception {
        var pool = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            var waiting = pool.submit(() -> coordinator.acquireRange(GROUP, TOPIC, "A", 10, 5_000));
            Thread.sleep(200);
            produceMessages(3);
            var grant = waiting.get(3, java.util.concurrent.TimeUnit.SECONDS);
            assertFalse(grant.isEmpty());
            assertEquals(0, grant.from());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void anExpiredRangeLeaseIsRedeliveredAsTheSameRange() throws Exception {
        produceInterleaved(10);
        var lost = coordinator.acquireRange(GROUP, TOPIC, "A", 4, 0);
        Thread.sleep(150);
        coordinator.expireLeases();

        var again = coordinator.acquireRange(GROUP, TOPIC, "B", 4, 0);
        assertEquals(lost.from(), again.from());
        assertEquals(lost.toExclusive(), again.toExclusive());
        assertEquals(lost.count(), again.count());
    }

    @Test
    void aPartlyRedeliveredRangeKeepsTheRemainder() throws Exception {
        produceInterleaved(12);
        var lost = coordinator.acquireRange(GROUP, TOPIC, "A", 12, 0);
        Thread.sleep(150);
        coordinator.expireLeases();

        var firstHalf = coordinator.acquireRange(GROUP, TOPIC, "B", 5, 0);
        var rest = coordinator.acquireRange(GROUP, TOPIC, "C", 100, 0);
        assertEquals(lost.from(), firstHalf.from());
        assertEquals(firstHalf.toExclusive(), rest.from(), "the remainder of the lost range follows");
        assertEquals(lost.toExclusive(), rest.toExclusive());
        assertEquals(12, firstHalf.count() + rest.count());
    }

    @Test
    void concurrentRangeConsumersGetDisjointRangesCoveringEverything() throws Exception {
        produceInterleaved(600);
        int consumers = 6;
        var pool = java.util.concurrent.Executors.newFixedThreadPool(consumers);
        var grants = java.util.Collections.synchronizedList(new java.util.ArrayList<ConsumerGroupCoordinator.RangeGrant>());
        java.util.concurrent.atomic.AtomicInteger total = new java.util.concurrent.atomic.AtomicInteger();
        var go = new java.util.concurrent.CountDownLatch(1);
        List<java.util.concurrent.Future<?>> futures = new java.util.ArrayList<>();
        for (int c = 0; c < consumers; c++) {
            final String id = "c" + c;
            futures.add(pool.submit(() -> {
                go.await();
                long deadline = System.currentTimeMillis() + 20_000;
                while (total.get() < 600 && System.currentTimeMillis() < deadline) {
                    var g = coordinator.acquireRange(GROUP, TOPIC, id, 37, 0);
                    if (g.isEmpty()) continue;
                    grants.add(g);
                    total.addAndGet(g.count());
                    coordinator.commitOffset(GROUP, TOPIC, id, g.toExclusive());
                }
                return null;
            }));
        }
        go.countDown();
        for (var f : futures) f.get(30, java.util.concurrent.TimeUnit.SECONDS);
        pool.shutdownNow();

        var sorted = new java.util.ArrayList<>(grants);
        sorted.sort(java.util.Comparator.comparingLong(ConsumerGroupCoordinator.RangeGrant::from));
        long expectedNext = sorted.get(0).from();
        java.util.Set<Long> offsets = new java.util.HashSet<>();
        for (var g : sorted) {
            assertEquals(expectedNext, g.from(), "ranges must be contiguous and must not overlap");
            expectedNext = g.toExclusive();
            for (var m : fetch(g)) {
                assertTrue(offsets.add(m.getOffset()), "offset in two ranges: " + m.getOffset());
            }
        }
        assertEquals(600, offsets.size(), "every message is in exactly one range");
    }

    @Test
    void aCommitAfterTheLeaseExpiredReportsTheLeaseWasLost() throws Exception {
        produceMessages(3);
        coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 3, 0);
        Thread.sleep(150);
        coordinator.expireLeases();

        var ex = assertThrows(java.util.concurrent.CompletionException.class,
                () -> coordinator.commitOffset(GROUP, TOPIC, "consumer-A", 3).join());
        assertTrue(ex.getCause() instanceof ConsumerGroupCoordinator.LeaseLostException);
        assertEquals(-1, offsetManager.fetch(GROUP, TOPIC));
    }

    @Test
    void repeatingACommitThatAlreadySucceededIsNotAnError() {
        produceMessages(3);
        coordinator.acquireMessages(GROUP, TOPIC, "consumer-A", 3, 0);
        coordinator.commitOffset(GROUP, TOPIC, "consumer-A", 3).join();

        assertDoesNotThrow(() -> coordinator.commitOffset(GROUP, TOPIC, "consumer-A", 3).join(),
                "a retried commit after a lost response must not be reported as a failure");
        assertEquals(3, offsetManager.fetch(GROUP, TOPIC));
    }

    @Test
    void repeatingACommitHeldBehindAnEarlierUncommittedRangeIsNotAnError() {
        produceMessages(10);
        coordinator.acquireMessages(GROUP, TOPIC, "A", 5, 0);   // [0,5) stays uncommitted
        coordinator.acquireMessages(GROUP, TOPIC, "B", 5, 0);   // [5,10)
        coordinator.commitOffset(GROUP, TOPIC, "B", 10).join(); // recorded, but cannot advance past A's hole
        assertEquals(-1, offsetManager.fetch(GROUP, TOPIC));

        assertDoesNotThrow(() -> coordinator.commitOffset(GROUP, TOPIC, "B", 10).join());
        assertEquals(-1, offsetManager.fetch(GROUP, TOPIC), "still must not skip A's range");
    }

    @Test
    void aCommitForALeaseGrantedByAPreviousLeaderIsRejectedAfterTheTermChanges() throws Exception {
        var raft = new com.drmq.broker.raft.RaftNode("n1", 9092, List.of(), messageStore, offsetManager, tempDir);
        setField(raft, "state", com.drmq.broker.raft.RaftState.LEADER);
        setField(raft, "currentTerm", 1L);
        try (var c = new ConsumerGroupCoordinator(messageStore, offsetManager, raft, 60_000)) {
            produceMessages(10);
            assertEquals(5, c.acquireMessages(GROUP, TOPIC, "A", 5, 0).size());

            setField(raft, "currentTerm", 2L);   // leadership was lost and regained: the lease is gone

            var ex = assertThrows(java.util.concurrent.CompletionException.class,
                    () -> c.commitOffset(GROUP, TOPIC, "A", 5).join());
            assertTrue(ex.getCause() instanceof ConsumerGroupCoordinator.LeaseLostException);
            assertEquals(-1, offsetManager.fetch(GROUP, TOPIC));
        } finally {
            raft.stop();
        }
    }
}
