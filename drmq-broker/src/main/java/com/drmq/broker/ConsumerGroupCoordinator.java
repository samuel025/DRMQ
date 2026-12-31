package com.drmq.broker;

import com.drmq.protocol.StoredMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import com.drmq.broker.raft.RaftNode;

/**
 * Coordinates message consumption across multiple consumers within a consumer group.
 *
 * <h3>Design: Broker-Side Offset Leasing</h3>

 *
 * <h3>Key Concepts</h3>
 * <ul>
 *   <li><b>dispatchOffset</b> — the next offset to hand out; always ≥ committedOffset</li>
 *   <li><b>committedOffset</b> — the highest contiguously committed offset (persisted for crash recovery)</li>
 *   <li><b>Lease</b> — a range of offsets assigned to a specific consumer, with an expiry time</li>
 * </ul>
 */
public class ConsumerGroupCoordinator implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(ConsumerGroupCoordinator.class);

    static final long DEFAULT_LEASE_TIMEOUT_MS = 30_000;

    private static final long LEASE_CHECK_INTERVAL_MS = 5_000;

    private final MessageStore messageStore;
    private final OffsetManager offsetManager;
    private final RaftNode raftNode;
    private final long leaseTimeoutMs;
    private final int maxDeliveries;
    private final String dlqTopicPrefix;

    /** group/topic → GroupTopicState */
    private final ConcurrentHashMap<String, GroupTopicState> groupStates = new ConcurrentHashMap<>();

    private final ScheduledExecutorService leaseReaper;

    public static final int DEFAULT_MAX_DELIVERIES = 5;
    public static final String DEFAULT_DLQ_PREFIX = "dlq.";

    public ConsumerGroupCoordinator(MessageStore messageStore, OffsetManager offsetManager) {
        this(messageStore, offsetManager, null, DEFAULT_LEASE_TIMEOUT_MS, DEFAULT_MAX_DELIVERIES, DEFAULT_DLQ_PREFIX);
    }

    public ConsumerGroupCoordinator(MessageStore messageStore, OffsetManager offsetManager, long leaseTimeoutMs) {
        this(messageStore, offsetManager, null, leaseTimeoutMs, DEFAULT_MAX_DELIVERIES, DEFAULT_DLQ_PREFIX);
    }

    public ConsumerGroupCoordinator(MessageStore messageStore, OffsetManager offsetManager,
                                     RaftNode raftNode, long leaseTimeoutMs) {
        this(messageStore, offsetManager, raftNode, leaseTimeoutMs, DEFAULT_MAX_DELIVERIES, DEFAULT_DLQ_PREFIX);
    }

    public ConsumerGroupCoordinator(MessageStore messageStore, OffsetManager offsetManager,
                                     RaftNode raftNode, long leaseTimeoutMs,
                                     int maxDeliveries, String dlqTopicPrefix) {
        this.messageStore = messageStore;
        this.offsetManager = offsetManager;
        this.raftNode = raftNode;
        this.leaseTimeoutMs = leaseTimeoutMs;
        this.maxDeliveries = maxDeliveries > 0 ? maxDeliveries : 5;
        this.dlqTopicPrefix = dlqTopicPrefix != null ? dlqTopicPrefix : "dlq.";

        this.leaseReaper = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lease-reaper");
            t.setDaemon(true);
            return t;
        });
        this.leaseReaper.scheduleAtFixedRate(
                () -> {
                    try {
                        expireLeases();
                    } catch (Throwable t) { // an escaping exception would cancel all future runs
                        logger.error("Lease expiry pass failed", t);
                    }
                }, LEASE_CHECK_INTERVAL_MS, LEASE_CHECK_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Group state lives only in memory on the leader. If this node has become leader in a newer term than the
     * one the state was built in, other leaders may have committed offsets since, so the leases and ranges
     * here are stale and would redeliver already-committed messages. Rebuild from the replicated committed
     * offset instead. Outstanding leases are dropped; their messages are simply redelivered (at-least-once).
     *
     * Must be called while holding state.lock.
     */
    private void reseedIfNewLeadership(GroupTopicState state) {
        if (raftNode == null || !raftNode.isLeader()) return;
        long term = raftNode.getCurrentTerm();
        if (state.epochTerm == term) return;

        long committed = Math.max(0, offsetManager.fetch(state.group, state.topic));
        if (state.epochTerm >= 0) {
            logger.info("Leadership term changed {} -> {}: reseeding group={}, topic={} from committed offset {}",
                    state.epochTerm, term, state.group, state.topic, committed);
        }
        state.epochTerm = term;
        state.dispatchOffset = committed;
        state.committedOffset = committed;
        state.activeLeases.clear();
        state.committedRanges.clear();
        state.members.clear();
        state.deliveryCounts.clear();
        state.deliveryCounts.putAll(raftNode.getDeliveryCounts(state.group, state.topic));
        state.redelivery.clear();
    }

    static long deadLetterProducerId(String group, String sourceTopic) {
        long h = 0xcbf29ce484222325L;
        for (byte b : ("dlq\0" + group + "\0" + sourceTopic).getBytes(java.nio.charset.StandardCharsets.UTF_8)) {
            h ^= (b & 0xffL);
            h *= 0x100000001b3L;
        }
        return h | Long.MIN_VALUE;
    }

    private boolean hasDeadLetters(String group, String topic) {
        long pid = deadLetterProducerId(group, topic);
        String dlqTopic = getDlqTopicName(group, topic);
        return raftNode != null ? raftNode.hasProducer(pid, dlqTopic) : messageStore.standaloneDedup().knows(pid, dlqTopic);
    }

    private boolean isDeadLettered(String group, String topic, long offset) {
        long pid = deadLetterProducerId(group, topic);
        String dlqTopic = getDlqTopicName(group, topic);
        return raftNode != null
                ? raftNode.hasStoredSequence(pid, dlqTopic, offset + 1)
                : messageStore.standaloneDedup().isStored(pid, dlqTopic, offset + 1);
    }

    private List<StoredMessage> withoutDeadLettered(GroupTopicState state, String group, String topic, List<StoredMessage> messages) {
        if (messages.isEmpty() || !hasDeadLetters(group, topic)) return messages;
        List<StoredMessage> live = new ArrayList<>(messages.size());
        List<CommittedRange> dead = new ArrayList<>();
        for (StoredMessage m : messages) {
            if (isDeadLettered(group, topic, m.getOffset())) {
                dead.add(new CommittedRange(m.getOffset(), m.getOffset() + 1));
            } else {
                live.add(m);
            }
        }
        if (!dead.isEmpty()) {
            state.lock.lock();
            try {
                state.committedRanges.addAll(dead);
                advanceCommittedOffset(state, group, topic);
            } finally {
                state.lock.unlock();
            }
        }
        return live;
    }

    private void publishDeliveryCount(String group, String topic, long offset, int attempts) {
        if (raftNode != null && raftNode.isLeader()) {
            raftNode.proposeDeliveryCountAsync(group, topic, offset, attempts)
                    .exceptionally(e -> {
                        logger.debug("Could not replicate the delivery count for group={}, topic={}, offset={}", group, topic, offset, e);
                        return null;
                    });
        }
    }

    /** Queue [from, to) for redelivery, coalescing with neighbours. Must hold state.lock. */
    private static void addRedelivery(GroupTopicState state, long from, long to) {
        if (from >= to) return;
        var below = state.redelivery.floorEntry(from);
        if (below != null && below.getValue() >= from) {
            from = below.getKey();
            to = Math.max(to, below.getValue());
        }
        var above = state.redelivery.ceilingEntry(from);
        while (above != null && above.getKey() <= to) {
            to = Math.max(to, above.getValue());
            state.redelivery.remove(above.getKey());
            above = state.redelivery.ceilingEntry(from);
        }
        state.redelivery.put(from, to);
    }

    private GroupTopicState stateFor(String group, String topic) {
        return groupStates.computeIfAbsent(groupKey(group, topic), k -> {
            long committed = offsetManager.fetch(group, topic);
            long startOffset = committed >= 0 ? committed : 0;
            logger.info("Initializing group state: group={}, topic={}, startOffset={}", group, topic, startOffset);
            return new GroupTopicState(group, topic, startOffset);
        });
    }

    /**
     * Acquire a batch of messages for a consumer within a group.
     * The broker assigns the next available offset range and creates a lease.
     *
     * @param group      the consumer group name
     * @param topic      the topic to consume from
     * @param consumerId the unique consumer instance ID
     * @param maxMessages maximum messages to return
     * @param timeoutMs  long-poll timeout (0 = return immediately)
     * @return the messages assigned to this consumer (may be empty)
     */
    public List<StoredMessage> acquireMessages(String group, String topic, String consumerId, int maxMessages, long timeoutMs) {
        GroupTopicState state = stateFor(group, topic);

        long fromOffset;
        long rangeEnd = -1; // >= 0 when serving a redelivery range instead of fresh messages
        state.lock.lock();
        try {
            reseedIfNewLeadership(state);
            var pending = state.redelivery.firstEntry();
            // A consumer that still holds a lease only gets fresh messages (leases are one contiguous range).
            if (pending != null && !state.activeLeases.containsKey(consumerId)) {
                fromOffset = pending.getKey();
                rangeEnd = pending.getValue();
            } else {
                fromOffset = state.dispatchOffset;
            }
        } finally {
            state.lock.unlock();
        }

        if (rangeEnd < 0) {
            return acquireFresh(state, group, topic, consumerId, maxMessages, timeoutMs);
        }

        List<StoredMessage> messages;
        {
            final long end = rangeEnd;
            List<StoredMessage> raw = messageStore.getMessages(topic, fromOffset, maxMessages).stream()
                    .filter(m -> m.getOffset() < end).toList();
            messages = withoutDeadLettered(state, group, topic, raw);
            if (messages.isEmpty() && !raw.isEmpty()) {
                long skipTo = raw.get(raw.size() - 1).getOffset() + 1;
                state.lock.lock();
                try {
                    Long cur = state.redelivery.get(fromOffset);
                    if (cur != null && cur == end) {
                        state.redelivery.remove(fromOffset);
                        addRedelivery(state, skipTo, end);
                    }
                } finally {
                    state.lock.unlock();
                }
                return acquireMessages(group, topic, consumerId, maxMessages, timeoutMs);
            }
            if (messages.isEmpty()) {
                // Nothing left to read in this range (e.g. only gaps): drop it and serve something else.
                state.lock.lock();
                try {
                    Long cur = state.redelivery.get(fromOffset);
                    if (cur != null && cur == end) {
                        state.redelivery.remove(fromOffset);
                    }
                } finally {
                    state.lock.unlock();
                }
                return acquireMessages(group, topic, consumerId, maxMessages, timeoutMs);
            }
        }

        if (messages.isEmpty()) {
            return messages;
        }

        state.lock.lock();
        try {
            reseedIfNewLeadership(state);
            long lastOffset = messages.get(messages.size() - 1).getOffset();
            long leaseEnd = lastOffset + 1;

            return grantRedelivery(state, group, topic, consumerId, fromOffset, rangeEnd, leaseEnd)
                    ? messages : Collections.emptyList(); // false: the range changed while we were reading

        } finally {
            state.lock.unlock();
        }
    }

    /**
     * Dispatch fresh (never delivered) messages. One consumer at a time reads from the dispatch offset and
     * takes its lease, so no consumer reads a range that another is about to be given. When nothing is
     * available the wait for new messages happens with no lock held, so long-polling consumers wait
     * together instead of queueing behind one another.
     */
    private List<StoredMessage> acquireFresh(GroupTopicState state, String group, String topic,
                                             String consumerId, int maxMessages, long timeoutMs) {
        long deadline = System.currentTimeMillis() + Math.max(0, timeoutMs);
        while (true) {
            long fromOffset;
            state.readLock.lock();
            try {
                state.lock.lock();
                try {
                    reseedIfNewLeadership(state);
                    if (!state.redelivery.isEmpty() && !state.activeLeases.containsKey(consumerId)) {
                        // A lease expired or was nacked while we waited: redelivery goes before fresh messages.
                        fromOffset = -1;
                    } else {
                        fromOffset = state.dispatchOffset;
                    }
                } finally {
                    state.lock.unlock();
                }
                if (fromOffset < 0) {
                    return acquireMessages(group, topic, consumerId, maxMessages, 0);
                }

                List<StoredMessage> messages = messageStore.getMessages(topic, fromOffset, maxMessages);
                if (!messages.isEmpty()) {
                    state.lock.lock();
                    try {
                        return leaseFresh(state, group, topic, consumerId, fromOffset, messages);
                    } finally {
                        state.lock.unlock();
                    }
                }
            } finally {
                state.readLock.unlock();
            }

            long remaining = deadline - System.currentTimeMillis();
            if (timeoutMs <= 0 || remaining <= 0) {
                return Collections.emptyList();
            }
            // Wait for data without holding any lock. A one-message probe is enough to know it arrived.
            if (messageStore.waitForMessages(topic, fromOffset, 1, remaining).isEmpty()) {
                return Collections.emptyList();
            }
        }
    }

    /** Create the lease for freshly read messages. Must hold state.readLock and state.lock. */
    private List<StoredMessage> leaseFresh(GroupTopicState state, String group, String topic, String consumerId,
                                           long fromOffset, List<StoredMessage> messages) {
        long leaseEnd = messages.get(messages.size() - 1).getOffset() + 1;
        List<StoredMessage> live = withoutDeadLettered(state, group, topic, messages);
        if (live.isEmpty()) {
            reseedIfNewLeadership(state);
            if (state.dispatchOffset == fromOffset) {
                state.dispatchOffset = leaseEnd;
            }
            return Collections.emptyList();
        }
        return grantFresh(state, group, topic, consumerId, fromOffset, leaseEnd) ? live : Collections.emptyList();
    }

    /**
     * Lease [fromOffset, leaseEnd) of fresh messages to a consumer and advance the dispatch offset.
     * Must hold state.lock. Returns false when the dispatch offset is no longer fromOffset.
     */
    private boolean grantFresh(GroupTopicState state, String group, String topic, String consumerId,
                               long fromOffset, long leaseEnd) {
        reseedIfNewLeadership(state);

        // Any change (not just an advance): the dispatch offset may have moved (reseed, DLQ) while we
        // were reading, and handing out our stale range would skip or duplicate offsets.
        if (state.dispatchOffset != fromOffset) {
            return false;
        }
        state.members.add(consumerId);

        Lease existingLease = state.activeLeases.get(consumerId);
        long leaseStart = fromOffset;
        if (existingLease != null) {
            if (existingLease.toOffset == fromOffset) {
                leaseStart = existingLease.fromOffset; // contiguous: extend the lease
            } else {
                // Another consumer was dispatched the range in between, so the two cannot be merged
                // without claiming that consumer's offsets. Put the old remainder back up for redelivery.
                addRedelivery(state, existingLease.fromOffset, existingLease.toOffset);
            }
        }

        state.activeLeases.put(consumerId,
                new Lease(consumerId, leaseStart, leaseEnd, System.currentTimeMillis() + leaseTimeoutMs));
        state.dispatchOffset = leaseEnd;

        logger.debug("Leased offsets [{}, {}) to consumer {} in group={}, topic={}",
                leaseStart, leaseEnd, consumerId, group, topic);
        return true;
    }

    /**
     * Lease the start of a queued redelivery range [fromOffset, rangeEnd) as [fromOffset, leaseEnd) and put
     * the rest back. Must hold state.lock. Returns false if the range changed in the meantime.
     */
    private boolean grantRedelivery(GroupTopicState state, String group, String topic, String consumerId,
                                    long fromOffset, long rangeEnd, long leaseEnd) {
        reseedIfNewLeadership(state);
        Long cur = state.redelivery.get(fromOffset);
        if (cur == null || cur != rangeEnd || state.activeLeases.containsKey(consumerId)) {
            return false;
        }
        state.redelivery.remove(fromOffset);
        if (leaseEnd < rangeEnd) {
            state.redelivery.put(leaseEnd, rangeEnd);
        }
        state.members.add(consumerId);
        state.activeLeases.put(consumerId,
                new Lease(consumerId, fromOffset, leaseEnd, System.currentTimeMillis() + leaseTimeoutMs));
        logger.debug("Redelivering offsets [{}, {}) to consumer {} in group={}, topic={}",
                fromOffset, leaseEnd, consumerId, group, topic);
        return true;
    }

    /** A lease handed out without its messages: the topic's messages with offsets in [from, toExclusive). */
    public record RangeGrant(long from, long toExclusive, int count) {
        static final RangeGrant NONE = new RangeGrant(-1, -1, 0);
        public boolean isEmpty() { return count == 0; }
    }

    /**
     * Like {@link #acquireMessages} but grants only the lease: the consumer fetches the message bytes itself,
     * from any node that has them. The leader still decides who owns which offsets, so ordering, redelivery
     * and the no-overlap guarantee are exactly as before; what it saves is reading, serializing and sending
     * the payloads.
     *
     * @return the granted range (empty if nothing arrived within the timeout), or {@code null} if the range
     *         cannot be worked out from local files; the caller then uses {@link #acquireMessages}
     */
    public RangeGrant acquireRange(String group, String topic, String consumerId, int maxMessages, long timeoutMs) {
        GroupTopicState state = stateFor(group, topic);
        long deadline = System.currentTimeMillis() + Math.max(0, timeoutMs);
        while (true) {
            long from;
            state.readLock.lock();
            try {
                long rangeEnd = -1;
                state.lock.lock();
                try {
                    reseedIfNewLeadership(state);
                    var pending = state.redelivery.firstEntry();
                    if (pending != null && !state.activeLeases.containsKey(consumerId)) {
                        from = pending.getKey();
                        rangeEnd = pending.getValue();
                    } else {
                        from = state.dispatchOffset;
                    }
                } finally {
                    state.lock.unlock();
                }

                long maxOffset = rangeEnd >= 0 ? rangeEnd - 1 : Long.MAX_VALUE;
                MessageStore.RangePeek peek = messageStore.peekRange(topic, from, maxOffset, maxMessages);
                if (!peek.supported()) {
                    return null;
                }

                if (peek.count() > 0) {
                    state.lock.lock();
                    try {
                        boolean granted = rangeEnd >= 0
                                ? grantRedelivery(state, group, topic, consumerId, from, rangeEnd, peek.endExclusive())
                                : grantFresh(state, group, topic, consumerId, from, peek.endExclusive());
                        return granted ? new RangeGrant(from, peek.endExclusive(), peek.count()) : RangeGrant.NONE;
                    } finally {
                        state.lock.unlock();
                    }
                }

                if (rangeEnd >= 0) {
                    // Nothing left to read in this redelivery range (e.g. only gaps): drop it and look again.
                    state.lock.lock();
                    try {
                        Long cur = state.redelivery.get(from);
                        if (cur != null && cur == rangeEnd) {
                            state.redelivery.remove(from);
                        }
                    } finally {
                        state.lock.unlock();
                    }
                    continue;
                }
            } finally {
                state.readLock.unlock();
            }

            long remaining = deadline - System.currentTimeMillis();
            if (timeoutMs <= 0 || remaining <= 0) {
                return RangeGrant.NONE;
            }
            // Wait for data with no lock held, so long-polling consumers wait together.
            if (messageStore.waitForMessages(topic, from, 1, remaining).isEmpty()) {
                return RangeGrant.NONE;
            }
        }
    }

    /**
     * Commit an offset for a consumer within a group.
     * Clears the consumer's active lease and advances the group's committed offset
     * if all prior leases have also been committed.
     *
     * @param group      the consumer group name
     * @param topic      the topic
     * @param consumerId the consumer instance ID
     * @param offset     the next offset to read (last processed + 1)
     */
    public java.util.concurrent.CompletableFuture<Void> commitOffset(String group, String topic, String consumerId, long offset) {
        // Creating the state here (instead of writing the offset straight through when none exists) matters after a
        // failover: the new leader has no state yet, and a commit for a lease the old leader granted must be judged
        // against this leader's own record of what it has leased, not applied blindly.
        GroupTopicState state = stateFor(group, topic);

        state.lock.lock();
        try {
            reseedIfNewLeadership(state);
            Lease lease = state.activeLeases.get(consumerId);

            if (lease == null && !alreadyCommitted(state, offset)) {
                return java.util.concurrent.CompletableFuture.failedFuture(new LeaseLostException(consumerId, group, topic, offset));
            }

            if (lease != null) {
                // A client can only commit what it was given: clamp to the lease (also bounds the cleanup loop).
                long upTo = Math.min(offset, lease.toOffset);
                if (upTo > lease.fromOffset) {
                    state.committedRanges.add(new CommittedRange(lease.fromOffset, upTo));
                    for (long i = lease.fromOffset; i < upTo; i++) {
                        state.deliveryCounts.remove(i);
                    }
                }
                if (upTo >= lease.toOffset) {
                    state.activeLeases.remove(consumerId);
                    state.members.remove(consumerId);
                } else if (upTo > lease.fromOffset) {
                    // Partial commit (e.g. per-message commits): keep the uncommitted remainder leased so it is
                    // committed later or redelivered on expiry, instead of leaving a permanent hole.
                    state.activeLeases.put(consumerId, new Lease(consumerId, upTo, lease.toOffset,
                            System.currentTimeMillis() + leaseTimeoutMs));
                }
                logger.debug("Consumer {} committed offset {} for group={}, topic={} (lease [{}, {}))",
                        consumerId, offset, group, topic, lease.fromOffset, lease.toOffset);
            }

            return advanceCommittedOffset(state, group, topic);

        } finally {
            state.lock.unlock();
        }
    }

    /** True if everything below {@code offset} is already committed or recorded as committed (a repeated commit). */
    private static boolean alreadyCommitted(GroupTopicState state, long offset) {
        if (offset <= state.committedOffset) {
            return true;
        }
        for (CommittedRange range : state.committedRanges) {
            if (range.fromOffset < offset && offset <= range.toOffset) {
                return true;
            }
        }
        return false;
    }

    /**
     * A commit from a consumer that holds no lease covering it: the lease expired and was reassigned, or the leader
     * changed and this one never granted it. Nothing was recorded, so the messages will be delivered again.
     */
    public static class LeaseLostException extends RuntimeException {
        public LeaseLostException(String consumerId, String group, String topic, long offset) {
            super("LEASE_LOST: consumer " + consumerId + " holds no lease for group=" + group + ", topic=" + topic
                    + " covering offset " + offset + " (it expired, was reassigned, or the leader changed); "
                    + "the messages will be redelivered");
        }
    }

    /**
     * Advance the group's committed offset by merging contiguous committed ranges.
     * Only commits to the OffsetManager when the offset actually advances.
     */
    private java.util.concurrent.CompletableFuture<Void> advanceCommittedOffset(GroupTopicState state, String group, String topic) {
        state.committedRanges.sort(Comparator.comparingLong(r -> r.fromOffset));

        long current = state.committedOffset;
        List<CommittedRange> inFlightRanges = new ArrayList<>();
        Iterator<CommittedRange> it = state.committedRanges.iterator();

        while (it.hasNext()) {
            CommittedRange range = it.next();
            if (range.fromOffset <= current) {
                if (range.toOffset > current) {
                    current = range.toOffset;
                }
                inFlightRanges.add(range);
                it.remove(); 
            } else {
                break;
            }
        }

        if (current > state.committedOffset) {
            final long targetOffset = current;
            if (raftNode != null && raftNode.isLeader()) {
                return raftNode.proposeOffsetCommitAsync(group, topic, targetOffset).handle((idx, ex) -> {
                    state.lock.lock();
                    try {
                        if (ex != null) {
                            state.committedRanges.addAll(inFlightRanges);
                            logger.warn("Failed to commit offset to Raft. Restored pending ranges for retry.", ex);
                            throw new CompletionException(ex);
                        } else {
                            state.committedOffset = Math.max(state.committedOffset, targetOffset);
                            logger.debug("Advanced committed offset to {} for group={}, topic={} via Raft", targetOffset, group, topic);
                        }
                    } finally {
                        state.lock.unlock();
                    }
                    return null;
                });
            } else if (raftNode != null) {
                state.committedRanges.addAll(inFlightRanges);
                return CompletableFuture.failedFuture(new RuntimeException("NOT_LEADER:" + (raftNode.getLeaderAddress() != null ? raftNode.getLeaderAddress() : "UNKNOWN")));
            } else {
                // Standalone mode
                state.committedOffset = targetOffset;
                offsetManager.commit(group, topic, targetOffset);
                logger.debug("Advanced committed offset to {} for group={}, topic={} (Standalone)", targetOffset, group, topic);
                return CompletableFuture.completedFuture(null);
            }
        }
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Periodic task: expire leases that have not been committed in time.
     * Increments delivery counts and routes to DLQ if max deliveries exceeded,
     * otherwise rewinds the dispatch offset so the expired range can be re-dispatched.
     */
    void expireLeases() {
        long now = System.currentTimeMillis();

        for (Map.Entry<String, GroupTopicState> entry : groupStates.entrySet()) {
            GroupTopicState state = entry.getValue();
            String group = state.group;
            String topic = state.topic;

            state.lock.lock();
            try {
                expireLeasesLocked(entry.getKey(), state, group, topic, now);
            } catch (RuntimeException e) {
                // One bad group must not stop the reaper: an uncaught exception cancels the scheduled task.
                logger.error("Lease expiry failed for {}", entry.getKey(), e);
            } finally {
                state.lock.unlock();
            }
        }
    }

    private void expireLeasesLocked(String stateKey, GroupTopicState state, String group, String topic, long now) {
        Iterator<Map.Entry<String, Lease>> it = state.activeLeases.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<String, Lease> leaseEntry = it.next();
            Lease lease = leaseEntry.getValue();
            if (now < lease.expiresAt) continue;

            long badOffset = lease.fromOffset;
            int attempts = state.deliveryCounts.merge(badOffset, 1, Integer::sum);
            publishDeliveryCount(group, topic, badOffset, attempts);

            logger.warn("Lease expired for consumer {} in {}: offsets [{}, {}). Attempt {} of {}.",
                    leaseEntry.getKey(), stateKey, lease.fromOffset, lease.toOffset, attempts, maxDeliveries);

            if (attempts >= maxDeliveries) {
                routeToDlq(state, group, topic, badOffset);
                addRedelivery(state, badOffset + 1, lease.toOffset);
            } else {
                addRedelivery(state, lease.fromOffset, lease.toOffset);
            }
            state.members.remove(leaseEntry.getKey());
            it.remove();
        }
    }


    public boolean isGroupActive(String group, String topic) {
        String key = groupKey(group, topic);
        GroupTopicState state = groupStates.get(key);
        return state != null && !state.members.isEmpty();
    }

    /**
     * Get the number of active consumers in a group for a specific topic.
     */
    public int getConsumerCount(String group, String topic) {
        GroupTopicState state = groupStates.get(groupKey(group, topic));
        return state != null ? state.members.size() : 0;
    }

    /**
     * Get the number of active leases across all groups.
     */
    public int getActiveLeasesCount() {
        int total = 0;
        for (GroupTopicState state : groupStates.values()) {
            total += state.activeLeases.size();
        }
        return total;
    }


    /**
     * Explicitly reject (NACK) a message offset for a consumer within a group.
     * Increments the delivery count for the offset. If the count exceeds
     * {@code maxDeliveries}, the message is routed to the DLQ topic and the
     * consumer group advances past it. Otherwise, the offset is rewound for
     * immediate redelivery.
     *
     * @param group      the consumer group name
     * @param topic      the topic
     * @param consumerId the consumer instance ID
     * @param offset     the offset of the message being rejected
     * @return true if the message was routed to the DLQ, false if it was requeued
     */
    public boolean nackOffset(String group, String topic, String consumerId, long offset) {
        String key = groupKey(group, topic);
        GroupTopicState state = groupStates.get(key);

        if (state == null) {
            logger.warn("NACK for unknown group state: group={}, topic={}, offset={}", group, topic, offset);
            return false;
        }

        state.lock.lock();
        try {
            reseedIfNewLeadership(state);
            Lease lease = state.activeLeases.get(consumerId);
            if (lease == null || offset < lease.fromOffset || offset >= lease.toOffset) {
                // A consumer may only reject messages it currently holds; anything else would let one
                // client push another consumer's messages towards the DLQ.
                logger.warn("Ignoring NACK for offset {} not leased to consumer {}: group={}, topic={}",
                        offset, consumerId, group, topic);
                return false;
            }
            state.activeLeases.remove(consumerId);
            state.members.remove(consumerId);

            int attempts = state.deliveryCounts.merge(offset, 1, Integer::sum);
            publishDeliveryCount(group, topic, offset, attempts);
            logger.info("NACK received: group={}, topic={}, consumer={}, offset={}, attempt {} of {}",
                    group, topic, consumerId, offset, attempts, maxDeliveries);

            if (attempts >= maxDeliveries) {
                routeToDlq(state, group, topic, offset);
                addRedelivery(state, lease.fromOffset, offset);
                addRedelivery(state, offset + 1, lease.toOffset);
                return true;
            } else {
                addRedelivery(state, lease.fromOffset, lease.toOffset);
                return false;
            }
        } finally {
            state.lock.unlock();
        }
    }

    /**
     * Route a poison message to the Dead-Letter Queue topic.
     * Fetches the original message, produces it to the DLQ topic, then
     * advances the consumer group past the bad offset.
     *
     * Must be called while holding state.lock.
     */
    private void routeToDlq(GroupTopicState state, String group, String topic, long badOffset) {
        String dlqTopic = getDlqTopicName(group, topic);
        
        long nextOffset = badOffset + 1;

        java.util.concurrent.CompletableFuture.runAsync(() -> {
            try {
                List<StoredMessage> messages = messageStore.getMessages(topic, badOffset, 1);
                if (!messages.isEmpty()) {
                    StoredMessage original = messages.get(0);
                    com.google.protobuf.ByteString payload = original.getPayload();
                    String key = original.hasKey() ? original.getKey() : null;

                    java.util.concurrent.CompletableFuture<Long> produceFuture;
                    if (raftNode != null && raftNode.isLeader()) {
                        produceFuture = raftNode.proposeAsync(dlqTopic, payload, key, original.getTimestamp(),
                                deadLetterProducerId(group, topic), badOffset + 1);
                    } else if (raftNode != null) {
                        logger.error("Failed to route poison message to DLQ: Not Leader");
                        produceFuture = java.util.concurrent.CompletableFuture.failedFuture(new RuntimeException("NOT_LEADER"));
                    } else {
                        produceFuture = java.util.concurrent.CompletableFuture.completedFuture(
                            messageStore.standaloneDedup().append(dlqTopic, payload, key, original.getTimestamp(),
                                    deadLetterProducerId(group, topic), badOffset + 1)
                        );
                    }

                    produceFuture.whenComplete((offset, ex) -> {
                        if (ex == null) {
                            logger.warn("Routed poison message to DLQ: offset={} from topic={} -> {}",
                                    badOffset, topic, dlqTopic);
                            
                            state.lock.lock();
                            try {
                                state.committedRanges.add(new CommittedRange(badOffset, nextOffset));
                                advanceCommittedOffset(state, group, topic);
                                state.deliveryCounts.remove(badOffset);
                            } finally {
                                state.lock.unlock();
                            }
                        } else {
                            logger.error("Failed to route poison message to DLQ: topic={}, offset={}", topic, badOffset, ex);
                            state.lock.lock();
                            try {
                                addRedelivery(state, badOffset, nextOffset); // try again later
                            } finally {
                                state.lock.unlock();
                            }
                        }
                    });
                } else {
                    // The message is gone (e.g. retention). Skip it rather than leave a permanent hole that
                    // would stall the committed offset forever.
                    logger.error("Failed to fetch poison message for DLQ routing; skipping: topic={}, offset={}",
                            topic, badOffset);
                    state.lock.lock();
                    try {
                        state.committedRanges.add(new CommittedRange(badOffset, nextOffset));
                        advanceCommittedOffset(state, group, topic);
                        state.deliveryCounts.remove(badOffset);
                    } finally {
                        state.lock.unlock();
                    }
                }
            } catch (Exception e) {
                logger.error("Failed to route message to DLQ topic {}: {}", dlqTopic, e.getMessage(), e);
                state.lock.lock();
                try {
                    addRedelivery(state, badOffset, nextOffset);
                } finally {
                    state.lock.unlock();
                }
            }
        });
    }

    /**
     * Build the DLQ topic name for a given group and topic.
     */
    public String getDlqTopicName(String group, String topic) {
        // Group names are free-form but topic names are not: map anything outside the topic alphabet to '_'
        // so a group like "my group" cannot produce a DLQ topic the store would reject.
        return dlqTopicPrefix + group.replaceAll("[^A-Za-z0-9._-]", "_") + "." + topic;
    }


    @Override
    public void close() {
        leaseReaper.shutdownNow();
        try {
            leaseReaper.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String groupKey(String group, String topic) {
        return group + "/" + topic;
    }


    /**
     * Per (group, topic) coordination state.
     */
    private static class GroupTopicState {
        final String group;
        final String topic;
        final ReentrantLock lock = new ReentrantLock();

        // Serializes the disk read + lease assignment of fresh dispatch. Without it every consumer that polls
        // at the same time reads the same range from the log and all but one throw the result away.
        // Never held while waiting for new messages. Lock order: readLock, then lock.
        final ReentrantLock readLock = new ReentrantLock(true);

        long dispatchOffset;

        long committedOffset;

        // Raft term in which this in-memory state was built (-1 = never). See reseedIfNewLeadership.
        long epochTerm = -1;

        // Active leases: consumerId → Lease 
        final Map<String, Lease> activeLeases = new LinkedHashMap<>();

        // Ranges that have been committed but not yet merged into committedOffset. 
        final List<CommittedRange> committedRanges = new ArrayList<>();

        // All consumer IDs currently participating in this group/topic. 
        final Set<String> members = new LinkedHashSet<>();

        // Offset ranges (from -> exclusive end) whose lease expired or was nacked and which must be handed out
        // again. Kept apart from dispatchOffset so that redelivery never re-dispatches ranges that other
        // consumers still hold leases on.
        final TreeMap<Long, Long> redelivery = new TreeMap<>();

        // Delivery attempt counts per offset for DLQ tracking.
        final Map<Long, Integer> deliveryCounts = new HashMap<>();

        GroupTopicState(String group, String topic, long startOffset) {
            this.group = group;
            this.topic = topic;
            this.dispatchOffset = startOffset;
            this.committedOffset = startOffset;
        }
    }

    /**
     * A lease grants a consumer exclusive access to a range of offsets.
     */
    private static class Lease {
        final String consumerId;
        final long fromOffset;    
        final long toOffset;     
        final long expiresAt;     

        Lease(String consumerId, long fromOffset, long toOffset, long expiresAt) {
            this.consumerId = consumerId;
            this.fromOffset = fromOffset;
            this.toOffset = toOffset;
            this.expiresAt = expiresAt;
        }
    }

    /**
     * A range of offsets that a consumer has successfully committed.
     */
    private static class CommittedRange {
        final long fromOffset;  
        final long toOffset;    

        CommittedRange(long fromOffset, long toOffset) {
            this.fromOffset = fromOffset;
            this.toOffset = toOffset;
        }
    }
}
