package com.drmq.client;

import com.drmq.protocol.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * DRMQ Consumer client for reading messages from topics.
 *
 * <p>Supports bootstrap servers: provide multiple broker addresses so the consumer
 * can automatically failover to another broker if the current one dies.</p>
 *
 * <h3>Consumption Modes</h3>
 * <ul>
 *   <li><b>Group mode</b> (default when consumerGroup is set): Multiple consumer
 *       instances can join the same group. The broker coordinates offset dispatch
 *       so each message is delivered to exactly one consumer in the group.
 *       Different groups each receive all messages (fan-out).</li>
 *   <li><b>Single mode</b> (when {@code useGroupMode(false)} is called): The consumer
 *       manages its own offset locally and sends raw offset-based ConsumeRequests.</li>
 * </ul>
 */
public class DRMQConsumer implements AutoCloseable {
    private static final Logger logger = LoggerFactory.getLogger(DRMQConsumer.class);
    private static final int DEFAULT_PORT = 9092;
    private static final int CONNECT_TIMEOUT_MS = 10_000;
    private static final int DEFAULT_MAX_MESSAGES = 100;
    private static final long DEFAULT_POLL_TIMEOUT_MS = 1000;
    private static final int MAX_RETRIES = 5;
    private static final long RECONNECT_DELAY_MS = 500; 

    private String host;
    private int port;
    private final String consumerGroup;
    private final String consumerId;
    private final List<String[]> bootstrapServers;
    private int currentServerIndex = 0;

    private Socket socket;
    private DataInputStream inputStream;
    private DataOutputStream outputStream;
    private volatile boolean connected = false;

    private final Map<String, Long> topicOffsets = new HashMap<>();
    private final Object pollLock = new Object();
    private volatile boolean autoCommit = false;
    private volatile boolean groupMode = false;

    // Group mode only: take the lease from the leader but fetch the message bytes from another node.
    private volatile boolean fetchFromFollowers = false;
    private final Map<String, ReplicaConnection> replicaConnections = new HashMap<>();
    private final Map<String, Long> replicaRetryAfterMs = new HashMap<>();
    private int nextReplicaIndex = 0;
    private final java.util.concurrent.atomic.AtomicLong messagesFromReplicas = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong messagesFromLeaderFallback = new java.util.concurrent.atomic.AtomicLong();
    private static final long REPLICA_WAIT_MS = 500;
    private static final long REPLICA_BUDGET_MS = 2_000;
    private static final long REPLICA_COOLDOWN_MS = 5_000;



    public DRMQConsumer() {
        this("localhost", DEFAULT_PORT, null);
    }

    /**
     * Create a consumer with multiple bootstrap servers for failover (Single Mode).
     */
    public DRMQConsumer(String bootstrapServersStr) {
        this(bootstrapServersStr, null);
    }

    public DRMQConsumer(String host, int port) {
        this(host, port, null);
    }

    public DRMQConsumer(String host, int port, String consumerGroup) {
        this.consumerGroup = consumerGroup;
        this.groupMode = (consumerGroup != null && !consumerGroup.trim().isEmpty());
        this.consumerId = UUID.randomUUID().toString();
        List<String[]> parsed = host != null && host.contains(",") ? parseBootstrapServers(host) : List.of();
        if (!parsed.isEmpty()) {
            this.bootstrapServers = new ArrayList<>(parsed);
            this.currentServerIndex = ThreadLocalRandom.current().nextInt(bootstrapServers.size());
            this.host = bootstrapServers.get(currentServerIndex)[0];
            this.port = Integer.parseInt(bootstrapServers.get(currentServerIndex)[1]);
            logger.warn("Comma-separated bootstrap list passed as host; using parsed servers and ignoring port {}", port);
        } else {
            this.host = host;
            this.port = port;
            this.bootstrapServers = new ArrayList<>();
            this.bootstrapServers.add(new String[]{host, String.valueOf(port)});
        }
    }



    /**
     * Create a consumer with multiple bootstrap servers for failover (Group Mode if consumerGroup is provided).
     * Format: "host1:port1,host2:port2,host3:port3"
     */
    public DRMQConsumer(String bootstrapServersStr, String consumerGroup) {
        this.consumerGroup = consumerGroup;
        this.groupMode = (consumerGroup != null && !consumerGroup.trim().isEmpty());
        this.consumerId = UUID.randomUUID().toString();
        this.bootstrapServers = new ArrayList<>(parseBootstrapServers(bootstrapServersStr));
        if (bootstrapServers.isEmpty()) {
            throw new IllegalArgumentException("No valid bootstrap servers: " + bootstrapServersStr);
        }
        this.currentServerIndex = ThreadLocalRandom.current().nextInt(bootstrapServers.size());
        this.host = bootstrapServers.get(currentServerIndex)[0];
        this.port = Integer.parseInt(bootstrapServers.get(currentServerIndex)[1]);
    }

    /**
     * Enable or disable auto-commit after poll(). Default is false.
     */
    public void setAutoCommit(boolean autoCommit) {
        this.autoCommit = autoCommit;
    }

    public boolean isAutoCommit() {
        return autoCommit;
    }


    /**
     * In group mode, fetch the message bytes from a follower instead of from the leader. The leader still decides
     * which offsets this consumer owns (so ordering, redelivery and the no-duplicate rules are unchanged); it
     * only skips reading and sending the payloads. Needs bootstrap servers that list more than one node, and
     * falls back to the leader whenever a follower is unreachable, behind, or missing the data.
     * Off by default.
     */
    public void setFetchFromFollowers(boolean enabled) {
        this.fetchFromFollowers = enabled;
    }

    public boolean isFetchFromFollowers() {
        return fetchFromFollowers;
    }

    /** Messages this consumer received from followers (see {@link #setFetchFromFollowers}). */
    public long getMessagesFromFollowers() {
        return messagesFromReplicas.get();
    }

    /** Messages that had to be fetched from the leader because no follower could serve them. */
    public long getMessagesFromLeaderFallback() {
        return messagesFromLeaderFallback.get();
    }

    public void setGroupMode(boolean groupMode) {
        this.groupMode = groupMode;
    }

    public boolean isGroupMode() {
        return groupMode;
    }

    public String getConsumerId() {
        return consumerId;
    }

    private static List<String[]> parseBootstrapServers(String bootstrapServersStr) {
        List<String[]> parsed = new ArrayList<>();
        if (bootstrapServersStr == null || bootstrapServersStr.isBlank()) {
            return parsed;
        }
        for (String server : bootstrapServersStr.split(",")) {
            String[] parts = server.trim().split(":");
            if (parts.length == 2) {
                parsed.add(parts);
            }
        }
        return parsed;
    }

    private volatile com.drmq.protocol.security.ConnectionSecurity security = com.drmq.protocol.security.ConnectionSecurity.NONE;

    /**
     * Use TLS and/or a shared token when connecting to brokers (see {@link com.drmq.protocol.security.ConnectionSecurity}).
     * Call before {@code connect()}.
     */
    public void setSecurity(com.drmq.protocol.security.ConnectionSecurity security) {
        this.security = security == null ? com.drmq.protocol.security.ConnectionSecurity.NONE : security;
    }

    public void connect() throws IOException {
        ensureConnectedWithRetry();
    }

    private void connectInternal() throws IOException {
        if (connected && socket != null && !socket.isClosed()) {
            return;
        }
        connected = false;
        if (socket != null && !socket.isClosed()) {
            closeConnection();
        }

        socket = security.open(host, port, CONNECT_TIMEOUT_MS);
        socket.setTcpNoDelay(true);
        inputStream = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 65536));
        outputStream = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream(), 65536));
        connected = true;

        logger.info("Connected to DRMQ broker at {}:{} as group '{}'", host, port, consumerGroup);
    }

    /**
     * Ensures connected state with automatic retries across all bootstrap servers.
     * Tries to connect to the current broker, and if that fails, cycles through
     * all bootstrap servers before giving up.
     */
    private void ensureConnectedWithRetry() throws IOException {
        if (connected && socket != null && !socket.isClosed()) {
            return;
        }
        if (socket != null && socket.isClosed()) {
            closeConnection();
        }

        IOException lastException = null;
        int totalAttempts = MAX_RETRIES * bootstrapServers.size();

        for (int attempt = 0; attempt < totalAttempts; attempt++) {
            try {
                connectInternal();
                return;  
            } catch (com.drmq.protocol.security.ConnectionSecurity.AuthenticationFailedException e) {
                closeConnection();
                throw e; // the same token will be refused by every broker; do not retry
            } catch (IOException e) {
                logger.debug("Connection to {}:{} failed (attempt {}/{}): {}",
                        host, port, attempt + 1, totalAttempts, e.getMessage());
                lastException = e;
                closeConnection();
                rotateToNextServer();
                try { Thread.sleep(RECONNECT_DELAY_MS); } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted during connection retry", ie);
                }
            }
        }

        throw new IOException("Failed to connect after " + totalAttempts + " attempts: " +
                (lastException != null ? lastException.getMessage() : "unknown error"));
    }

    /**
     * Close and reopen the connection, cycling to the next bootstrap server.
     */
    private void reconnect() throws IOException {
        closeConnection();
        rotateToNextServer();
        ensureConnectedWithRetry();
        for (Map.Entry<String, Long> entry : topicOffsets.entrySet()) {
            logger.info("Re-subscribing to topic '{}' at offset {} on new broker",
                    entry.getKey(), entry.getValue());
        }
    }

    /**
     * Rotate to the next bootstrap server in the list.
     */
    private void rotateToNextServer() {
        if (bootstrapServers.size() <= 1) return;
        currentServerIndex = (currentServerIndex + 1) % bootstrapServers.size();
        String[] next = bootstrapServers.get(currentServerIndex);
        this.host = next[0];
        this.port = Integer.parseInt(next[1]);
        logger.info("Switching to next broker: {}:{}", host, port);
    }

    private void syncServerIndexToCurrent() {
        for (int i = 0; i < bootstrapServers.size(); i++) {
            String[] server = bootstrapServers.get(i);
            if (server.length != 2) {
                continue;
            }
            try {
                int serverPort = Integer.parseInt(server[1]);
                if (server[0].equals(host) && serverPort == port) {
                    currentServerIndex = i;
                    return;
                }
            } catch (NumberFormatException ignored) {
            }
        }
    }

    /**
     * Close the current connection without closing the consumer.
     */
    private void closeConnection() {
        connected = false;
        try { if (inputStream != null) inputStream.close(); } catch (IOException ignored) {}
        try { if (outputStream != null) outputStream.close(); } catch (IOException ignored) {}
        try { if (socket != null && !socket.isClosed()) socket.close(); } catch (IOException ignored) {}
    }

    /**
     * Redirect to the leader if the broker indicates NOT_LEADER.
     * Returns true if a reconnect attempt was made.
     */
    private boolean tryRedirectToLeader(String errorMessage) throws IOException {
        if (errorMessage == null || !errorMessage.startsWith("NOT_LEADER:")) {
            return false;
        }

        String leaderAddr = parseLeaderAddress(errorMessage);
        if (leaderAddr != null) {
            this.host = leaderAddr.split(":")[0];
            this.port = Integer.parseInt(leaderAddr.split(":")[1]);
            syncServerIndexToCurrent();
            closeConnection();
            ensureConnectedWithRetry();
            logger.info("Redirected to leader {}:{}", host, port);
            return true;
        }

        reconnect();
        return true;
    }

    /**
     * Extracts and validates the leader "host:port" from a NOT_LEADER error message.
     * Returns null if the address is missing, UNKNOWN, or malformed.
     */
    private String parseLeaderAddress(String errorMessage) {
        String leader = errorMessage.substring("NOT_LEADER:".length());
        if ("UNKNOWN".equals(leader)) return null;

        String[] parts = leader.split(":");
        if (parts.length != 2) return null;

        try {
            Integer.parseInt(parts[1]);
            return leader;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Subscribe to a topic. In group mode, the broker manages offsets.
     * In single mode, resumes from the broker-committed offset automatically.
     * If no offset has been committed yet, starts from offset 0.
     */
    public void subscribe(String topic) throws IOException {
        ensureConnectedWithRetry();
        if (groupMode) {
            topicOffsets.put(topic, -1L); 
            logger.info("Subscribed to topic '{}' in group mode (group='{}', consumerId='{}')",
                    topic, consumerGroup, consumerId);
        } else {
            topicOffsets.put(topic, 0L);
            logger.info("Subscribed to topic '{}' from offset 0 (Single Mode)", topic);
        }
    }

    /**
     * Subscribe to a topic, overriding to a specific offset.
     * Useful for replaying or skipping messages.
     */
    public void subscribe(String topic, long fromOffset) throws IOException {
        ensureConnectedWithRetry();
        topicOffsets.put(topic, fromOffset);
        logger.info("Subscribed to topic '{}' from explicit offset {} (group='{}')", topic, fromOffset, consumerGroup);
    }

    /**
     * Subscribe to a topic, starting from the first message at or after the given timestamp.
     * Overrides the current offset for the topic.
     */
    public void seekByTime(String topic, long timestamp) throws IOException {
        long offset = doSearchOffsetByTime(topic, timestamp);
        if (offset >= 0) {
            topicOffsets.put(topic, offset);
            if (groupMode) {
                setCommittedOffset(topic, offset);
            }
            logger.info("Subscribed to topic '{}' from time-based offset {} (timestamp={})", topic, offset, timestamp);
        } else {
            logger.warn("Could not find any offset for topic '{}' at or after timestamp {}", topic, timestamp);
        }
    }

    private long doSearchOffsetByTime(String topic, long timestamp) throws IOException {
        int attempts = 0;
        while (attempts < MAX_RETRIES) {
            try {
                ensureConnectedWithRetry();
                return sendSearchOffsetRequest(topic, timestamp);
            } catch (IOException e) {
                if (e.getMessage() != null && e.getMessage().contains("Error searching offset")) {
                    throw e;
                }
                attempts++;
                if (attempts >= MAX_RETRIES) {
                    throw new IOException("Failed to search offset by time after retries", e);
                }
                reconnect();
            }
        }
        return -1;
    }

    private long sendSearchOffsetRequest(String topic, long timestamp) throws IOException {
        SearchOffsetByTimeRequest request = SearchOffsetByTimeRequest.newBuilder()
                .setTopic(topic)
                .setTimestamp(timestamp)
                .build();

        sendEnvelope(MessageEnvelope.newBuilder()
                .setType(MessageType.SEARCH_OFFSET_BY_TIME_REQUEST)
                .setPayload(request.toByteString())
                .build());
        MessageEnvelope responseEnvelope = receiveEnvelope();

        if (responseEnvelope.getType() == MessageType.SEARCH_OFFSET_BY_TIME_RESPONSE) {
            SearchOffsetByTimeResponse resp = SearchOffsetByTimeResponse.parseFrom(responseEnvelope.getPayload());
            return resp.getOffset();
        }

        if (responseEnvelope.getType() == MessageType.PRODUCE_RESPONSE) {
            ProduceResponse errorResp = ProduceResponse.parseFrom(responseEnvelope.getPayload());
            if (tryRedirectToLeader(errorResp.getErrorMessage())) {
                return sendSearchOffsetRequest(topic, timestamp);
            }
            throw new IOException("Error searching offset by time: " + errorResp.getErrorMessage());
        }

        throw new IOException("Unexpected response type: " + responseEnvelope.getType());
    }

    public List<ConsumedMessage> poll() throws IOException {
        return poll(DEFAULT_MAX_MESSAGES, DEFAULT_POLL_TIMEOUT_MS);
    }

    public List<ConsumedMessage> poll(int maxMessages) throws IOException {
        return poll(maxMessages, DEFAULT_POLL_TIMEOUT_MS);
    }

    /**
     * Poll for messages with a specific max count and long-poll timeout.
     * Automatically reconnects to another broker if the connection is lost.
     *
     * @param maxMessages maximum number of messages to fetch per topic
     * @param timeoutMs   how long the broker should wait for messages before
     *                    returning empty (0 = return immediately / short poll)
     */
    public List<ConsumedMessage> poll(int maxMessages, long timeoutMs) throws IOException {
        ensureConnectedWithRetry();

        synchronized (pollLock) {
            try {
                return doPoll(maxMessages, timeoutMs);
            } catch (IOException e) {
                // Connection broken — reconnect and retry once
                logger.warn("Poll failed ({}), reconnecting to another broker...", e.getMessage());
                reconnect();
                return doPoll(maxMessages, timeoutMs);
            }
        }
    }

    private List<ConsumedMessage> doPoll(int maxMessages, long timeoutMs) throws IOException {
        List<ConsumedMessage> allMessages = new ArrayList<>();

        for (Map.Entry<String, Long> entry : topicOffsets.entrySet()) {
            String topic = entry.getKey();
            long fromOffset = entry.getValue();

            List<ConsumedMessage> messages;
            if (groupMode) {
                messages = fetchMessages(topic, 0, maxMessages, timeoutMs);
            } else {
                messages = fetchMessages(topic, fromOffset, maxMessages, timeoutMs);
            }
            allMessages.addAll(messages);

            if (!messages.isEmpty()) {
                long nextOffset = messages.get(messages.size() - 1).offset() + 1;
                topicOffsets.put(topic, nextOffset);
                if (groupMode && autoCommit) {
                    // Best effort: the messages were already fetched, and an uncommitted lease is simply
                    // redelivered, so a rejected auto-commit is logged rather than failing the poll.
                    commitOffsetToBroker(topic, nextOffset, false, true);
                }
            }
        }

        return allMessages;
    }


    /**
     * Manually commit a specific offset to the broker.
     * Only supported in consumer group mode.
     */
    public void commit(String topic, long offset) throws IOException {
        if (!groupMode) {
            throw new IllegalStateException("Commit offset is only supported in consumer group mode (in single mode, offsets are managed locally by the client)");
        }
        ensureConnectedWithRetry();
        topicOffsets.put(topic, offset);
        commitOffsetToBroker(topic, offset, true, true);
        logger.debug("Manually committed offset {} for topic '{}'", offset, topic);
    }

    /**
     * Set the group's committed offset for a topic directly, without acknowledging any messages (for example to
     * seek or reset a group). Unlike {@link #commit}, this does not name a consumer, so the broker applies it
     * without checking it against a lease. Only supported in consumer group mode.
     */
    public void setCommittedOffset(String topic, long offset) throws IOException {
        if (!groupMode) {
            throw new IllegalStateException("Committed offsets are only supported in consumer group mode");
        }
        ensureConnectedWithRetry();
        topicOffsets.put(topic, offset);
        commitOffsetToBroker(topic, offset, true, false);
    }

    /**
     * Explicitly reject (NACK) a specific offset for a topic.
     * This signals the broker that processing failed. The broker will either
     * redeliver the message to another consumer or route it to the Dead-Letter Queue
     * if the maximum delivery attempts threshold has been reached.
     */
    public boolean nack(String topic, long offset) throws IOException {
        if (!groupMode) {
            throw new IllegalStateException("NACK is only supported in consumer group mode");
        }
        ensureConnectedWithRetry();
        boolean routedToDlq = nackOffsetToBrokerWithRetry(topic, offset, MAX_RETRIES);
        if (routedToDlq) {
            logger.info("NACKed offset {} for topic '{}' - message routed to DLQ", offset, topic);
        } else {
            logger.debug("NACKed offset {} for topic '{}' - message requeued", offset, topic);
        }
        return routedToDlq;
    }

    public long getCurrentOffset(String topic) {
        return topicOffsets.getOrDefault(topic, 0L);
    }

    public String getConsumerGroup() {
        return consumerGroup;
    }

    /**
     * Ask the broker for the last committed offset for this group/topic.
     * Returns 0 if no offset has been committed yet.
     * Automatically retries with failover if the connection fails.
     */
    private long fetchOffsetFromBroker(String topic) throws IOException {
        if (consumerGroup == null) return 0L;
        return fetchOffsetFromBrokerWithRetry(topic, MAX_RETRIES);
    }

    private long fetchOffsetFromBrokerWithRetry(String topic, int retriesLeft) throws IOException {
        return executeWithRetry("fetch offset", () -> fetchOffsetFromBrokerInternal(topic));
    }

    private long fetchOffsetFromBrokerInternal(String topic) throws IOException {
        FetchOffsetRequest.Builder builder = FetchOffsetRequest.newBuilder()
                .setTopic(topic);
        if (consumerGroup != null) {
            builder.setConsumerGroup(consumerGroup);
        }
        FetchOffsetRequest request = builder.build();

        MessageEnvelope envelope = MessageEnvelope.newBuilder()
                .setType(MessageType.FETCH_OFFSET_REQUEST)
                .setPayload(request.toByteString())
                .build();

        sendEnvelope(envelope);

        MessageEnvelope responseEnvelope = receiveEnvelope();
        FetchOffsetResponse response = FetchOffsetResponse.parseFrom(responseEnvelope.getPayload());

        if (!response.getSuccess()) {
            if (tryRedirectToLeader(response.getErrorMessage())) {
                return fetchOffsetFromBrokerInternal(topic);
            }
            logger.warn("Failed to fetch offset from broker for topic '{}': {}", topic, response.getErrorMessage());
            return 0L;
        }

        long offset = response.getOffset();
        return offset < 0 ? 0L : offset;
    }

    /**
     * Push the current offset for this group/topic to the broker.
     * Automatically retries with failover if the connection fails.
     */
    private void commitOffsetToBroker(String topic, long offset, boolean strict, boolean acknowledge) throws IOException {
        executeWithRetry("commit offset", () -> {
            commitOffsetToBrokerInternal(topic, offset, strict, acknowledge);
            return null;
        });
    }

    /** The broker understood the request and refused it; retrying (or reconnecting) cannot help. */
    private static final class BrokerRejectedException extends IOException {
        BrokerRejectedException(String message) {
            super(message);
        }
    }

    private static IOException rejection(String what, String errorMessage) {
        // NOT_LEADER with no known leader is transient, so keep it retryable.
        return (errorMessage != null && errorMessage.startsWith("NOT_LEADER"))
                ? new IOException(what + ": " + errorMessage)
                : new BrokerRejectedException(what + ": " + errorMessage);
    }

    private void commitOffsetToBrokerInternal(String topic, long offset, boolean strict, boolean acknowledge) throws IOException {
        CommitOffsetRequest.Builder requestBuilder = CommitOffsetRequest.newBuilder()
                .setTopic(topic)
                .setOffset(offset);

        if (consumerGroup != null) {
            requestBuilder.setConsumerGroup(consumerGroup);
        }

        if (groupMode && acknowledge) {
            requestBuilder.setConsumerId(consumerId);
        }

        CommitOffsetRequest request = requestBuilder.build();

        MessageEnvelope envelope = MessageEnvelope.newBuilder()
                .setType(MessageType.COMMIT_OFFSET_REQUEST)
                .setPayload(request.toByteString())
                .build();

        sendEnvelope(envelope);

        MessageEnvelope responseEnvelope = receiveEnvelope();
        CommitOffsetResponse response = CommitOffsetResponse.parseFrom(responseEnvelope.getPayload());

        if (!response.getSuccess()) {
            if (tryRedirectToLeader(response.getErrorMessage())) {
                commitOffsetToBrokerInternal(topic, offset, strict, acknowledge);
                return;
            }
            logger.warn("Failed to commit offset {} for topic '{}': {}", offset, topic, response.getErrorMessage());
            if (strict) {
                // An explicit commit that silently did nothing would let the caller believe its work was
                // acknowledged and then see the messages redelivered.
                throw rejection("Commit failed", response.getErrorMessage());
            }
        } else {
            logger.debug("Committed offset {} for topic '{}' to broker", offset, topic);
        }
    }

    private boolean nackOffsetToBrokerWithRetry(String topic, long offset, int retriesLeft) throws IOException {
        return executeWithRetry("NACK offset", () -> nackOffsetToBrokerInternal(topic, offset));
    }

    private boolean nackOffsetToBrokerInternal(String topic, long offset) throws IOException {
        NackRequest.Builder requestBuilder = NackRequest.newBuilder()
                .setTopic(topic)
                .setOffset(offset);

        if (consumerGroup != null) {
            requestBuilder.setConsumerGroup(consumerGroup);
        }

        if (groupMode) {
            requestBuilder.setConsumerId(consumerId);
        }

        NackRequest request = requestBuilder.build();

        MessageEnvelope envelope = MessageEnvelope.newBuilder()
                .setType(MessageType.NACK_REQUEST)
                .setPayload(request.toByteString())
                .build();

        sendEnvelope(envelope);

        MessageEnvelope responseEnvelope = receiveEnvelope();
        NackResponse response = NackResponse.parseFrom(responseEnvelope.getPayload());

        if (!response.getSuccess()) {
            if (tryRedirectToLeader(response.getErrorMessage())) {
                return nackOffsetToBrokerInternal(topic, offset);
            }
            logger.warn("Failed to NACK offset {} for topic '{}': {}", offset, topic, response.getErrorMessage());
            throw rejection("NACK failed", response.getErrorMessage());
        }
        
        return response.getRoutedToDlq();
    }



    private List<ConsumedMessage> fetchMessages(String topic, long fromOffset, int maxMessages) throws IOException {
        return fetchMessages(topic, fromOffset, maxMessages, 0);
    }

    private List<ConsumedMessage> fetchMessages(String topic, long fromOffset, int maxMessages, long timeoutMs) throws IOException {
        return fetchMessagesWithRetry(topic, fromOffset, maxMessages, timeoutMs, MAX_RETRIES);
    }

    private List<ConsumedMessage> fetchMessagesWithRetry(String topic, long fromOffset, int maxMessages, long timeoutMs, int retriesLeft) throws IOException {
        return executeWithRetry("fetch messages", () -> fetchMessagesInternal(topic, fromOffset, maxMessages, timeoutMs));
    }

    private List<ConsumedMessage> fetchMessagesInternal(String topic, long fromOffset, int maxMessages, long timeoutMs) throws IOException {
        if (groupMode && fetchFromFollowers) {
            return fetchViaLease(topic, maxMessages, timeoutMs);
        }
        ConsumeRequest.Builder requestBuilder = ConsumeRequest.newBuilder()
                .setTopic(topic)
                .setFromOffset(fromOffset)
                .setMaxMessages(maxMessages)
                .setTimeoutMs(timeoutMs);


        if (groupMode) {
            requestBuilder.setConsumerGroup(consumerGroup);
            requestBuilder.setConsumerId(consumerId);
        }

        ConsumeRequest request = requestBuilder.build();

        MessageEnvelope envelope = MessageEnvelope.newBuilder()
                .setType(MessageType.CONSUME_REQUEST)
                .setPayload(request.toByteString())
                .build();

        sendEnvelope(envelope);

        MessageEnvelope responseEnvelope = receiveEnvelope();
        ConsumeResponse response = ConsumeResponse.parseFrom(responseEnvelope.getPayload());

        if (!response.getSuccess()) {
            if (tryRedirectToLeader(response.getErrorMessage())) {
                return fetchMessagesInternal(topic, fromOffset, maxMessages, timeoutMs);
            }
            throw new IOException("Consume failed: " + response.getErrorMessage());
        }

        List<ConsumedMessage> messages = new ArrayList<>();
        for (StoredMessage msg : response.getMessagesList()) {
            messages.add(new ConsumedMessage(
                    msg.getOffset(),
                    msg.getTopic(),
                    msg.getPayload().toByteArray(),
                    msg.hasKey() ? msg.getKey() : null,
                    msg.getTimestamp(),
                    msg.getStoredAt()
            ));
        }

        logger.debug("Fetched {} messages from topic '{}' starting at offset {}", messages.size(), topic, fromOffset);
        return messages;
    }

    private static ConsumedMessage toConsumed(StoredMessage msg) {
        return new ConsumedMessage(
                msg.getOffset(),
                msg.getTopic(),
                msg.getPayload().toByteArray(),
                msg.hasKey() ? msg.getKey() : null,
                msg.getTimestamp(),
                msg.getStoredAt());
    }

    /** Group poll that asks the leader for the lease only, then fetches that range from a follower. */
    private List<ConsumedMessage> fetchViaLease(String topic, int maxMessages, long timeoutMs) throws IOException {
        ConsumeRequest request = ConsumeRequest.newBuilder()
                .setTopic(topic)
                .setFromOffset(0)
                .setMaxMessages(maxMessages)
                .setTimeoutMs(timeoutMs)
                .setConsumerGroup(consumerGroup)
                .setConsumerId(consumerId)
                .setLeaseOnly(true)
                .build();
        sendEnvelope(MessageEnvelope.newBuilder()
                .setType(MessageType.CONSUME_REQUEST)
                .setPayload(request.toByteString())
                .build());
        ConsumeResponse response = ConsumeResponse.parseFrom(receiveEnvelope().getPayload());

        if (!response.getSuccess()) {
            if (tryRedirectToLeader(response.getErrorMessage())) {
                return fetchViaLease(topic, maxMessages, timeoutMs);
            }
            throw new IOException("Consume failed: " + response.getErrorMessage());
        }
        if (!response.hasLeaseFrom()) {
            // No lease: either nothing arrived in time, or the broker answered with the messages themselves
            // (an older broker, or a range it cannot work out without reading the data).
            List<ConsumedMessage> direct = new ArrayList<>();
            for (StoredMessage msg : response.getMessagesList()) {
                direct.add(toConsumed(msg));
            }
            return direct;
        }
        return fetchLeasedRange(topic, response.getLeaseFrom(), response.getLeaseTo(), response.getLeaseCount());
    }

    /**
     * Fetches exactly the messages of {@code topic} with offsets in [from, to): from a follower when one can
     * serve them, otherwise from the leader. The lease already belongs to this consumer, so a failure here only
     * delays delivery; an unfetched lease expires and is redelivered.
     */
    private List<ConsumedMessage> fetchLeasedRange(String topic, long from, long to, int count) throws IOException {
        List<ConsumedMessage> out = new ArrayList<>(count);
        long next = from;
        long deadline = System.currentTimeMillis() + REPLICA_BUDGET_MS;

        while (out.size() < count) {
            int wanted = count - out.size();
            List<StoredMessage> batch = null;
            String replicaKey = null;
            long remaining = deadline - System.currentTimeMillis();
            if (remaining > 0) {
                ReplicaConnection replica = pickReplica();
                if (replica != null) {
                    replicaKey = replica.key();
                    try {
                        batch = replica.fetch(topic, next, wanted, to, Math.min(REPLICA_WAIT_MS, remaining));
                    } catch (IOException e) {
                        logger.warn("Fetch from follower {} failed ({}); using the leader", replicaKey, e.getMessage());
                        dropReplica(replicaKey);
                    }
                }
            }

            boolean fromReplica = batch != null && !batch.isEmpty();
            if (!fromReplica) {
                batch = fetchRangeFromCurrentBroker(topic, next, wanted, to);
                if (batch.isEmpty()) {
                    break; // nothing more in this range (offsets that hold other topics' messages, or removed data)
                }
            }
            for (StoredMessage msg : batch) {
                out.add(toConsumed(msg));
            }
            (fromReplica ? messagesFromReplicas : messagesFromLeaderFallback).addAndGet(batch.size());
            next = batch.get(batch.size() - 1).getOffset() + 1;
        }
        return out;
    }

    private List<StoredMessage> fetchRangeFromCurrentBroker(String topic, long from, int max, long to) throws IOException {
        ConsumeRequest request = ConsumeRequest.newBuilder()
                .setTopic(topic)
                .setFromOffset(from)
                .setMaxMessages(max)
                .setTimeoutMs(0)
                .setToOffset(to)
                .build();
        sendEnvelope(MessageEnvelope.newBuilder()
                .setType(MessageType.CONSUME_REQUEST)
                .setPayload(request.toByteString())
                .build());
        ConsumeResponse response = ConsumeResponse.parseFrom(receiveEnvelope().getPayload());
        if (!response.getSuccess()) {
            throw new IOException("Consume failed: " + response.getErrorMessage());
        }
        return response.getMessagesList();
    }

    /** Next node other than the one we are connected to (the leader), skipping ones that recently failed. */
    private ReplicaConnection pickReplica() {
        List<String[]> candidates = new ArrayList<>();
        for (String[] server : bootstrapServers) {
            boolean isCurrent = server[0].equals(host) && Integer.parseInt(server[1]) == port;
            if (!isCurrent) {
                candidates.add(server);
            }
        }
        long now = System.currentTimeMillis();
        for (int tries = 0; tries < candidates.size(); tries++) {
            String[] server = candidates.get(Math.floorMod(nextReplicaIndex++, candidates.size()));
            String key = server[0] + ":" + server[1];
            if (replicaRetryAfterMs.getOrDefault(key, 0L) > now) {
                continue;
            }
            ReplicaConnection conn = replicaConnections.get(key);
            if (conn == null) {
                try {
                    conn = new ReplicaConnection(server[0], Integer.parseInt(server[1]), security);
                    replicaConnections.put(key, conn);
                } catch (IOException e) {
                    logger.debug("Cannot reach follower {}: {}", key, e.getMessage());
                    replicaRetryAfterMs.put(key, now + REPLICA_COOLDOWN_MS);
                    continue;
                }
            }
            return conn;
        }
        return null;
    }

    private void dropReplica(String key) {
        ReplicaConnection conn = replicaConnections.remove(key);
        if (conn != null) {
            conn.close();
        }
        replicaRetryAfterMs.put(key, System.currentTimeMillis() + REPLICA_COOLDOWN_MS);
    }

    private void closeReplicas() {
        for (ReplicaConnection conn : replicaConnections.values()) {
            conn.close();
        }
        replicaConnections.clear();
    }

    /** A second connection, to a node other than the leader, used only to read already-leased ranges. */
    private static final class ReplicaConnection {
        private final String host;
        private final int port;
        private final Socket socket;
        private final DataInputStream in;
        private final DataOutputStream out;

        ReplicaConnection(String host, int port, com.drmq.protocol.security.ConnectionSecurity security) throws IOException {
            this.host = host;
            this.port = port;
            this.socket = security.open(host, port, 1_000);
            try {
                socket.setTcpNoDelay(true);
                socket.setSoTimeout(5_000);
                in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 65536));
                out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream(), 65536));
            } catch (IOException e) {
                close();
                throw e;
            }
        }

        String key() {
            return host + ":" + port;
        }

        List<StoredMessage> fetch(String topic, long from, int max, long to, long waitMs) throws IOException {
            ConsumeRequest request = ConsumeRequest.newBuilder()
                    .setTopic(topic)
                    .setFromOffset(from)
                    .setMaxMessages(max)
                    .setTimeoutMs(waitMs)
                    .setToOffset(to)
                    .build();
            byte[] bytes = MessageEnvelope.newBuilder()
                    .setType(MessageType.CONSUME_REQUEST)
                    .setPayload(request.toByteString())
                    .build().toByteArray();
            out.writeInt(bytes.length);
            out.write(bytes);
            out.flush();

            int length = in.readInt();
            byte[] body = new byte[length];
            in.readFully(body);
            ConsumeResponse response = ConsumeResponse.parseFrom(MessageEnvelope.parseFrom(body).getPayload());
            if (!response.getSuccess()) {
                throw new IOException("follower rejected the fetch: " + response.getErrorMessage());
            }
            return response.getMessagesList();
        }

        void close() {
            try {
                socket.close();
            } catch (IOException ignored) {
                // closing a connection that is already broken
            }
        }
    }

    /**
     * Executes an operation with retry and broker failover.
     * On each failure, closes the connection, rotates to the next server, and retries.
     */
    private <T> T executeWithRetry(String operationName, RetryableOperation<T> operation) throws IOException {
        IOException lastException = null;

        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            try {
                ensureConnectedWithRetry();
                return operation.execute();
            } catch (BrokerRejectedException e) {
                throw e;
            } catch (IOException e) {
                lastException = e;
                logger.warn("Failed to {} from {}:{} (attempt {}/{}): {}",
                        operationName, host, port, attempt + 1, MAX_RETRIES, e.getMessage());
                closeConnection();
                rotateToNextServer();
                try { Thread.sleep(RECONNECT_DELAY_MS); } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted during " + operationName + " retry", ie);
                }
            }
        }

        throw new IOException("Failed to " + operationName + " after " + MAX_RETRIES + " attempts: " +
                (lastException != null ? lastException.getMessage() : "unknown error"));
    }

    @FunctionalInterface
    private interface RetryableOperation<T> {
        T execute() throws IOException;
    }



    private void sendEnvelope(MessageEnvelope envelope) throws IOException {
        byte[] bytes = envelope.toByteArray();
        outputStream.writeInt(bytes.length);
        outputStream.write(bytes);
        outputStream.flush();
    }

    private MessageEnvelope receiveEnvelope() throws IOException {
        int length = inputStream.readInt();
        byte[] bytes = new byte[length];
        inputStream.readFully(bytes);
        return MessageEnvelope.parseFrom(bytes);
    }

    @Override
    public void close() throws IOException {
        closeReplicas();
        if (connected) {
            try {
                if (outputStream != null) outputStream.close();
                if (inputStream != null) inputStream.close();
                if (socket != null) socket.close();
            } finally {
                connected = false;
                logger.info("Disconnected from broker");
            }
        }
    }


    public record ConsumedMessage(
            long offset,
            String topic,
            byte[] payload,
            String key,
            long timestamp,
            long storedAt
    ) {
        public String payloadAsString() {
            return new String(payload);
        }
    }
}
