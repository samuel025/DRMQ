package com.drmq.broker;

import com.drmq.broker.raft.RaftNode;
import com.drmq.broker.ClusterEventBuffer;
import com.drmq.protocol.*;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.group.ChannelGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.*;


public class ClientHandler extends SimpleChannelInboundHandler<io.netty.buffer.ByteBuf> {
    private static final Logger logger = LoggerFactory.getLogger(ClientHandler.class);

    private static final int MAX_BATCH_MESSAGES = 10000;
    private static final int MAX_PAYLOAD_BYTES = 10 * 1024 * 1024; // 10MB

    private final MessageStore messageStore;
    private final OffsetManager offsetManager;
    private final RaftNode raftNode;  
    private final ChannelGroup activeChannels;
    private final ConsumerGroupCoordinator groupCoordinator;

    private static final int RPC_THREAD_COUNT = Math.max(4, Runtime.getRuntime().availableProcessors());
    private static final int RPC_QUEUE_CAPACITY = 1000;

    private final ThreadPoolExecutor rpcExecutor;

    /** Null when authentication is off. */
    private final byte[] expectedToken;
    private boolean authenticated;
    private final byte[] peerTokenBytes;
    private boolean peerAuthenticated;

    public ClientHandler(MessageStore messageStore, OffsetManager offsetManager,
                         RaftNode raftNode, ChannelGroup activeChannels,
                         ConsumerGroupCoordinator groupCoordinator, ThreadPoolExecutor rpcExecutor) {
        this(messageStore, offsetManager, raftNode, activeChannels, groupCoordinator, rpcExecutor, null);
    }

    public ClientHandler(MessageStore messageStore, OffsetManager offsetManager,
                         RaftNode raftNode, ChannelGroup activeChannels,
                         ConsumerGroupCoordinator groupCoordinator, ThreadPoolExecutor rpcExecutor,
                         String authToken) {
        this(messageStore, offsetManager, raftNode, activeChannels, groupCoordinator, rpcExecutor, authToken, null);
    }

    public ClientHandler(MessageStore messageStore, OffsetManager offsetManager,
                         RaftNode raftNode, ChannelGroup activeChannels,
                         ConsumerGroupCoordinator groupCoordinator, ThreadPoolExecutor rpcExecutor,
                         String authToken, String peerToken) {
        this.peerTokenBytes = (peerToken == null || peerToken.isEmpty())
                ? null : peerToken.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        this.expectedToken = (authToken == null || authToken.isEmpty())
                ? null : authToken.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        this.authenticated = expectedToken == null;
        this.messageStore = messageStore;
        this.offsetManager = offsetManager;
        this.raftNode = raftNode;
        this.activeChannels = activeChannels;
        this.groupCoordinator = groupCoordinator;
        this.rpcExecutor = rpcExecutor;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        if (activeChannels != null) {
            activeChannels.add(ctx.channel());
        }
        BrokerMetrics.get().recordConnectionOpened();
        logger.info("Client connected: {}", ctx.channel().remoteAddress());
        ClusterEventBuffer.emitConnection(String.format("Client connected from %s", ctx.channel().remoteAddress()));
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        BrokerMetrics.get().recordConnectionClosed();
        logger.info("Client disconnected: {}", ctx.channel().remoteAddress());
        ClusterEventBuffer.emitConnection(String.format("Client disconnected: %s", ctx.channel().remoteAddress()));
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, io.netty.buffer.ByteBuf msg) throws Exception {
        try {
            java.nio.ByteBuffer nioBuffer = msg.nioBuffer();
            com.google.protobuf.CodedInputStream input = com.google.protobuf.CodedInputStream.newInstance(nioBuffer);
            MessageEnvelope envelope = MessageEnvelope.parseFrom(input);
            long correlationId = envelope.getCorrelationId();

            if (!authenticated) {
                handleUnauthenticated(ctx, envelope);
                return;
            }
            if (envelope.getType() == MessageType.AUTH_REQUEST) {
                // Authentication is off (or already done); answer so a client that always sends a token still works.
                if (peerTokenBytes != null && presentsPeerToken(envelope)) {
                    peerAuthenticated = true;
                }
                writeEnvelope(ctx, authResponse(true, ""), correlationId);
                return;
            }
            if (peerTokenBytes != null && !peerAuthenticated && isPeerMessage(envelope.getType())) {
                logger.warn("Refused {} from {}: Raft RPCs need the peer token", envelope.getType(), ctx.channel().remoteAddress());
                ctx.writeAndFlush(toBuffer(ctx, authResponse(false, "peer credential required"), correlationId))
                        .addListener(io.netty.channel.ChannelFutureListener.CLOSE);
                return;
            }

            noteRole(ctx, envelope.getType());
            handleMessage(envelope).thenAccept(response -> {
                if (dropProduceAckProbability > 0 && isProduceRequest(envelope.getType())
                        && java.util.concurrent.ThreadLocalRandom.current().nextDouble() < dropProduceAckProbability) {
                    ctx.close();
                    return;
                }
                MessageEnvelope tagged = correlationId != 0
                        ? response.toBuilder().setCorrelationId(correlationId).build()
                        : response;
                int size = tagged.getSerializedSize();
                io.netty.buffer.ByteBuf outBuf = ctx.alloc().directBuffer(size);
                try {
                    com.google.protobuf.CodedOutputStream output = com.google.protobuf.CodedOutputStream.newInstance(outBuf.nioBuffer(0, size));
                    tagged.writeTo(output);
                    output.flush();
                    outBuf.writerIndex(size);
                    ctx.writeAndFlush(outBuf);
                } catch (Exception e) {
                    outBuf.release();
                    logger.error("Failed to serialize response", e);
                }
            }).exceptionally(e -> {
                logger.error("Unhandled error processing request", e);
                return null;
            });
        } catch (Exception e) {
            logger.error("Uncaught exception in channelRead0", e);
            MessageEnvelope errorEnv = createErrorResponse("Server error: " + e.getMessage());
            int size = errorEnv.getSerializedSize();
            io.netty.buffer.ByteBuf outBuf = ctx.alloc().directBuffer(size);
            try {
                com.google.protobuf.CodedOutputStream output = com.google.protobuf.CodedOutputStream.newInstance(outBuf.nioBuffer(0, size));
                errorEnv.writeTo(output);
                output.flush();
                outBuf.writerIndex(size);
                ctx.writeAndFlush(outBuf);
            } catch (Exception ex) {
                outBuf.release();
                logger.error("Failed to serialize error response", ex);
            }
        }
    }

    /**
     * Before the token is accepted the only thing a connection may do is send it. Anything else, or a wrong token,
     * gets an error and the connection is closed.
     */
    private void handleUnauthenticated(ChannelHandlerContext ctx, MessageEnvelope envelope) throws IOException {
        boolean accepted = false;
        if (envelope.getType() == MessageType.AUTH_REQUEST) {
            byte[] presented = com.drmq.protocol.AuthRequest.parseFrom(envelope.getPayload())
                    .getToken().getBytes(java.nio.charset.StandardCharsets.UTF_8);
            accepted = java.security.MessageDigest.isEqual(presented, expectedToken); // constant-time comparison
            if (peerTokenBytes != null && java.security.MessageDigest.isEqual(presented, peerTokenBytes)) {
                accepted = true;
                peerAuthenticated = true;
            }
        }
        if (accepted) {
            authenticated = true;
            logger.info("Client authenticated: {}", ctx.channel().remoteAddress());
            writeEnvelope(ctx, authResponse(true, ""), envelope.getCorrelationId());
        } else {
            logger.warn("Rejected unauthenticated connection from {} ({})", ctx.channel().remoteAddress(),
                    envelope.getType() == MessageType.AUTH_REQUEST ? "wrong token" : "no token sent");
            ctx.writeAndFlush(toBuffer(ctx, authResponse(false, envelope.getType() == MessageType.AUTH_REQUEST
                    ? "invalid token" : "authentication required"), envelope.getCorrelationId()))
                    .addListener(io.netty.channel.ChannelFutureListener.CLOSE);
        }
    }

    private boolean presentsPeerToken(MessageEnvelope envelope) {
        try {
            byte[] presented = com.drmq.protocol.AuthRequest.parseFrom(envelope.getPayload())
                    .getToken().getBytes(java.nio.charset.StandardCharsets.UTF_8);
            return java.security.MessageDigest.isEqual(presented, peerTokenBytes);
        } catch (com.google.protobuf.InvalidProtocolBufferException e) {
            return false;
        }
    }

    private static boolean isPeerMessage(MessageType type) {
        return switch (type) {
            case REQUEST_VOTE_REQUEST, PRE_VOTE_REQUEST, APPEND_ENTRIES_REQUEST, REQUEST_TOPIC_OFFSETS_REQUEST,
                 INCREMENTAL_SNAPSHOT_CHUNK, INCREMENTAL_SNAPSHOT_DONE_REQUEST -> true;
            default -> false;
        };
    }

    private static MessageEnvelope authResponse(boolean success, String error) {
        return MessageEnvelope.newBuilder()
                .setType(MessageType.AUTH_RESPONSE)
                .setPayload(com.drmq.protocol.AuthResponse.newBuilder().setSuccess(success).setErrorMessage(error).build().toByteString())
                .build();
    }

    private static io.netty.buffer.ByteBuf toBuffer(ChannelHandlerContext ctx, MessageEnvelope envelope, long correlationId) {
        MessageEnvelope tagged = correlationId != 0 ? envelope.toBuilder().setCorrelationId(correlationId).build() : envelope;
        int size = tagged.getSerializedSize();
        io.netty.buffer.ByteBuf outBuf = ctx.alloc().directBuffer(size);
        try {
            com.google.protobuf.CodedOutputStream output = com.google.protobuf.CodedOutputStream.newInstance(outBuf.nioBuffer(0, size));
            tagged.writeTo(output);
            output.flush();
            outBuf.writerIndex(size);
            return outBuf;
        } catch (Exception e) {
            outBuf.release();
            throw new IllegalStateException("Failed to serialize response", e);
        }
    }

    private static void writeEnvelope(ChannelHandlerContext ctx, MessageEnvelope envelope, long correlationId) {
        ctx.writeAndFlush(toBuffer(ctx, envelope, correlationId));
    }

    private boolean isValidTopic(String topic) {
        return com.drmq.broker.persistence.LogManager.isValidTopicName(topic);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (cause instanceof java.net.SocketException || cause instanceof java.io.IOException) {
            logger.debug("Client disconnected with IO error: {}", cause.getMessage());
        } else {
            logger.error("Error handling client {}: {}", ctx.channel().remoteAddress(), cause.getMessage(), cause);
        }
        ctx.close();
    }

    private final double dropProduceAckProbability = Double.parseDouble(System.getProperty("drmq.test.dropProduceAckProbability", "0"));

    private static boolean isProduceRequest(MessageType type) {
        return type == MessageType.PRODUCE_REQUEST || type == MessageType.PRODUCE_BATCH_REQUEST || type == MessageType.ATOMIC_PRODUCE_REQUEST;
    }

    /** What a connection is for, judged by what it sends: counted by the dashboard instead of guessing from traffic. */
    public static final io.netty.util.AttributeKey<String> ROLE = io.netty.util.AttributeKey.valueOf("drmq.connection.role");
    public static final String ROLE_PRODUCER = "producer", ROLE_CONSUMER = "consumer", ROLE_PEER = "peer";

    private static void noteRole(ChannelHandlerContext ctx, MessageType type) {
        String role = switch (type) {
            case PRODUCE_REQUEST, PRODUCE_BATCH_REQUEST, ATOMIC_PRODUCE_REQUEST -> ROLE_PRODUCER;
            case CONSUME_REQUEST, COMMIT_OFFSET_REQUEST, FETCH_OFFSET_REQUEST, NACK_REQUEST, SEARCH_OFFSET_BY_TIME_REQUEST -> ROLE_CONSUMER;
            case REQUEST_VOTE_REQUEST, PRE_VOTE_REQUEST, APPEND_ENTRIES_REQUEST, REQUEST_TOPIC_OFFSETS_REQUEST,
                 INCREMENTAL_SNAPSHOT_CHUNK, INCREMENTAL_SNAPSHOT_DONE_REQUEST -> ROLE_PEER;
            default -> null;
        };
        if (role != null) ctx.channel().attr(ROLE).set(role);
    }

    private CompletableFuture<MessageEnvelope> handleMessage(MessageEnvelope envelope) throws IOException {
        return switch (envelope.getType()) {
            case PRODUCE_REQUEST -> handleProduceRequest(envelope);
            case PRODUCE_BATCH_REQUEST -> handleProduceBatchRequest(envelope);
            case CONSUME_REQUEST -> CompletableFuture.completedFuture(handleConsumeRequest(envelope));
            case COMMIT_OFFSET_REQUEST -> handleCommitOffsetRequest(envelope);
            case FETCH_OFFSET_REQUEST -> CompletableFuture.completedFuture(handleFetchOffsetRequest(envelope));
            case NACK_REQUEST -> CompletableFuture.completedFuture(handleNackRequest(envelope));
            case REQUEST_VOTE_REQUEST -> handleRequestVoteRequest(envelope);
            case PRE_VOTE_REQUEST -> handlePreVoteRequest(envelope);
            case APPEND_ENTRIES_REQUEST -> handleAppendEntriesRequest(envelope);
            case REQUEST_TOPIC_OFFSETS_REQUEST -> handleRequestTopicOffsetsRequest(envelope);
            case INCREMENTAL_SNAPSHOT_CHUNK -> handleIncrementalSnapshotChunk(envelope);
            case INCREMENTAL_SNAPSHOT_DONE_REQUEST -> handleIncrementalSnapshotDoneRequest(envelope);
            case SEARCH_OFFSET_BY_TIME_REQUEST -> CompletableFuture.completedFuture(handleSearchOffsetByTimeRequest(envelope));
            case ATOMIC_PRODUCE_REQUEST -> handleAtomicProduceRequest(envelope);
            default -> CompletableFuture.completedFuture(createErrorResponse("Unknown message type: " + envelope.getType()));
        };
    }

    private CompletableFuture<MessageEnvelope> handleProduceRequest(MessageEnvelope envelope) {
        long startNanos = System.nanoTime();
        try {
            ProduceRequest request = ProduceRequest.parseFrom(envelope.getPayload());

            String topic = request.getTopic();
            if (!isValidTopic(topic)) {
                return CompletableFuture.completedFuture(createProduceErrorResponse("Invalid topic name", ErrorCode.UNKNOWN_ERROR));
            }
            com.google.protobuf.ByteString payload = request.getPayload();
            long finalPayloadBytes = payload.size();
            
            if (finalPayloadBytes > MAX_PAYLOAD_BYTES) {
                return CompletableFuture.completedFuture(createProduceErrorResponse("Payload exceeds maximum size of " + MAX_PAYLOAD_BYTES + " bytes", ErrorCode.UNKNOWN_ERROR));
            }
            
            String key = request.hasKey() ? request.getKey() : null;
            long timestamp = request.getTimestamp();

            CompletableFuture<Long> offsetFuture;
            if (raftNode != null) {
                if (!raftNode.isLeader()) {
                    String leaderAddr = raftNode.getLeaderAddress();
                    return CompletableFuture.completedFuture(createProduceErrorResponse("NOT_LEADER:" +
                            (leaderAddr != null ? leaderAddr : "UNKNOWN"), ErrorCode.NOT_LEADER));
                }
                offsetFuture = raftNode.proposeAsync(topic, payload, key, timestamp, request.getProducerId(), request.getSequence());
            } else {
                offsetFuture = CompletableFuture.completedFuture(messageStore.standaloneDedup().append(topic, request.getPayload(), key, timestamp, request.getProducerId(), request.getSequence()));
            }

            return offsetFuture.thenApply(offset -> {
                logger.debug("Produced message: topic={}, offset={}", topic, offset);

                ProduceResponse response = ProduceResponse.newBuilder()
                        .setSuccess(true)
                        .setOffset(offset)
                        .build();

                BrokerMetrics.get().recordRequest("produce", true,
                    System.nanoTime() - startNanos, finalPayloadBytes, 1);

                return MessageEnvelope.newBuilder()
                        .setType(MessageType.PRODUCE_RESPONSE)
                        .setPayload(response.toByteString())
                        .build();
            }).exceptionally(e -> {
                logger.error("Error processing produce request", e);
                BrokerMetrics.get().recordRequest("produce", false,
                    System.nanoTime() - startNanos, finalPayloadBytes, 1);
                String msg = e != null ? e.getMessage() : "Unknown error";
                ErrorCode code = (msg != null && msg.contains("NOT_LEADER")) ? ErrorCode.NOT_LEADER : ErrorCode.UNKNOWN_ERROR;
                return createProduceErrorResponse(msg, code);
            });

        } catch (Exception e) {
            logger.error("Error processing produce request", e);
            BrokerMetrics.get().recordRequest("produce", false,
                System.nanoTime() - startNanos, 0, 1);
            return CompletableFuture.completedFuture(createProduceErrorResponse(e.getMessage(), ErrorCode.UNKNOWN_ERROR));
        }
    }

    private CompletableFuture<MessageEnvelope> handleProduceBatchRequest(MessageEnvelope envelope) {
        long startNanos = System.nanoTime();
        long payloadBytes = 0;
        int count = 0;
        try {
            ProduceBatchRequest request = ProduceBatchRequest.parseFrom(envelope.getPayload());

            String topic = request.getTopic();
            if (!isValidTopic(topic)) {
                return CompletableFuture.completedFuture(createProduceBatchErrorResponse("Invalid topic name", ErrorCode.UNKNOWN_ERROR));
            }
            count = request.getEntriesCount();
            final int finalBatchCount = count;

            if (finalBatchCount == 0) {
                return CompletableFuture.completedFuture(createProduceBatchErrorResponse("Batch must contain at least one message", ErrorCode.UNKNOWN_ERROR));
            }
            if (finalBatchCount > MAX_BATCH_MESSAGES) {
                return CompletableFuture.completedFuture(createProduceBatchErrorResponse("Batch exceeds maximum message count of " + MAX_BATCH_MESSAGES, ErrorCode.UNKNOWN_ERROR));
            }

            for (var entry : request.getEntriesList()) {
                payloadBytes += entry.getPayload().size();
            }
            final long finalPayloadBytes = payloadBytes;

            if (finalPayloadBytes > MAX_PAYLOAD_BYTES) {
                return CompletableFuture.completedFuture(createProduceBatchErrorResponse("Batch payload exceeds maximum size of " + MAX_PAYLOAD_BYTES + " bytes", ErrorCode.UNKNOWN_ERROR));
            }

            CompletableFuture<Long> offsetFuture;
            if (raftNode != null) {
                if (!raftNode.isLeader()) {
                    String leaderAddr = raftNode.getLeaderAddress();
                    return CompletableFuture.completedFuture(createProduceBatchErrorResponse("NOT_LEADER:" +
                            (leaderAddr != null ? leaderAddr : "UNKNOWN"), ErrorCode.NOT_LEADER));
                }
                offsetFuture = raftNode.proposeBatchAsync(topic, request.getEntriesList(), request.getProducerId(), request.getFirstSequence());
            } else {
                offsetFuture = CompletableFuture.completedFuture(messageStore.standaloneDedup().appendBatch(topic, request.getEntriesList(), request.getProducerId(), request.getFirstSequence()));
            }

            return offsetFuture.thenApply(baseOffset -> {
                logger.debug("Produced batch: topic={}, baseOffset={}, count={}", topic, baseOffset, finalBatchCount);

                ProduceBatchResponse response = ProduceBatchResponse.newBuilder()
                        .setSuccess(true)
                        .setBaseOffset(baseOffset)
                        .setCount(finalBatchCount)
                        .build();

                BrokerMetrics.get().recordRequest("produce_batch", true,
                    System.nanoTime() - startNanos, finalPayloadBytes, finalBatchCount);

                return MessageEnvelope.newBuilder()
                        .setType(MessageType.PRODUCE_BATCH_RESPONSE)
                        .setPayload(response.toByteString())
                        .build();
            }).exceptionally(e -> {
                logger.error("Error processing produce batch request", e);
                BrokerMetrics.get().recordRequest("produce_batch", false,
                    System.nanoTime() - startNanos, finalPayloadBytes, finalBatchCount);
                String msg = e != null ? e.getMessage() : "Unknown error";
                ErrorCode code = (msg != null && msg.contains("NOT_LEADER")) ? ErrorCode.NOT_LEADER : ErrorCode.UNKNOWN_ERROR;
                return createProduceBatchErrorResponse(msg, code);
            });

        } catch (Exception e) {
            logger.error("Error processing produce batch request", e);
            BrokerMetrics.get().recordRequest("produce_batch", false,
                System.nanoTime() - startNanos, payloadBytes, count);
            return CompletableFuture.completedFuture(createProduceBatchErrorResponse(e.getMessage(), ErrorCode.UNKNOWN_ERROR));
        }
    }

    private MessageEnvelope createProduceBatchErrorResponse(String errorMessage, ErrorCode errorCode) {
        ProduceBatchResponse response = ProduceBatchResponse.newBuilder()
                .setSuccess(false)
                .setErrorMessage(errorMessage != null ? errorMessage : "Unknown error")
                .setErrorCode(errorCode)
                .build();
        return MessageEnvelope.newBuilder()
                .setType(MessageType.PRODUCE_BATCH_RESPONSE)
                .setPayload(response.toByteString())
                .build();
    }

    private CompletableFuture<MessageEnvelope> handleAtomicProduceRequest(MessageEnvelope envelope) {
        long startNanos = System.nanoTime();
        long payloadBytes = 0;
        int count = 0;
        try {
            com.drmq.protocol.AtomicProduceRequest request = com.drmq.protocol.AtomicProduceRequest.parseFrom(envelope.getPayload());

            for (var slice : request.getSlicesList()) {
                if (!isValidTopic(slice.getTopic())) {
                    return CompletableFuture.completedFuture(createAtomicProduceErrorResponse("Invalid topic name: " + slice.getTopic(), ErrorCode.UNKNOWN_ERROR));
                }
                count += slice.getEntriesCount();
                for (var entry : slice.getEntriesList()) {
                    payloadBytes += entry.getPayload().size();
                }
            }
            final int finalBatchCount = count;
            final long finalPayloadBytes = payloadBytes;

            if (finalBatchCount == 0) {
                return CompletableFuture.completedFuture(createAtomicProduceErrorResponse("Atomic batch must contain at least one message", ErrorCode.UNKNOWN_ERROR));
            }
            if (finalPayloadBytes > MAX_PAYLOAD_BYTES) {
                return CompletableFuture.completedFuture(createAtomicProduceErrorResponse("Batch payload exceeds maximum size of " + MAX_PAYLOAD_BYTES + " bytes", ErrorCode.UNKNOWN_ERROR));
            }

            CompletableFuture<java.util.Map<String, Long>> offsetsFuture;
            if (raftNode != null) {
                if (!raftNode.isLeader()) {
                    String leaderAddr = raftNode.getLeaderAddress();
                    return CompletableFuture.completedFuture(createAtomicProduceErrorResponse("NOT_LEADER:" +
                            (leaderAddr != null ? leaderAddr : "UNKNOWN"), ErrorCode.NOT_LEADER));
                }
                offsetsFuture = raftNode.proposeAtomicBatchAsync(request.getSlicesList(), request.getProducerId(), request.getSequence());
            } else {
                offsetsFuture = CompletableFuture.completedFuture(messageStore.standaloneDedup().appendAtomicBatch(request.getSlicesList(), request.getProducerId(), request.getSequence()));
            }

            return offsetsFuture.thenApply(offsets -> {
                logger.debug("Produced atomic batch: topics={}, count={}", offsets.keySet(), finalBatchCount);

                com.drmq.protocol.AtomicProduceResponse response = com.drmq.protocol.AtomicProduceResponse.newBuilder()
                        .setSuccess(true)
                        .putAllBaseOffsets(offsets)
                        .build();

                BrokerMetrics.get().recordRequest("atomic_produce", true,
                    System.nanoTime() - startNanos, finalPayloadBytes, finalBatchCount);

                return MessageEnvelope.newBuilder()
                        .setType(MessageType.ATOMIC_PRODUCE_RESPONSE)
                        .setPayload(response.toByteString())
                        .build();
            }).exceptionally(e -> {
                logger.error("Error processing atomic produce request", e);
                BrokerMetrics.get().recordRequest("atomic_produce", false,
                    System.nanoTime() - startNanos, finalPayloadBytes, finalBatchCount);
                String msg = e != null ? e.getMessage() : "Unknown error";
                ErrorCode code = (msg != null && msg.contains("NOT_LEADER")) ? ErrorCode.NOT_LEADER : ErrorCode.UNKNOWN_ERROR;
                return createAtomicProduceErrorResponse(msg, code);
            });

        } catch (Exception e) {
            logger.error("Error processing atomic produce request", e);
            BrokerMetrics.get().recordRequest("atomic_produce", false,
                System.nanoTime() - startNanos, payloadBytes, count);
            return CompletableFuture.completedFuture(createAtomicProduceErrorResponse(e.getMessage(), ErrorCode.UNKNOWN_ERROR));
        }
    }

    private MessageEnvelope createAtomicProduceErrorResponse(String errorMessage, ErrorCode errorCode) {
        com.drmq.protocol.AtomicProduceResponse response = com.drmq.protocol.AtomicProduceResponse.newBuilder()
                .setSuccess(false)
                .setErrorMessage(errorMessage != null ? errorMessage : "Unknown error")
                .setErrorCode(errorCode)
                .build();
        return MessageEnvelope.newBuilder()
                .setType(MessageType.ATOMIC_PRODUCE_RESPONSE)
                .setPayload(response.toByteString())
                .build();
    }

    private MessageEnvelope handleConsumeRequest(MessageEnvelope envelope) throws IOException {
        long startNanos = System.nanoTime();
        try {
            ConsumeRequest request = ConsumeRequest.parseFrom(envelope.getPayload());

            String topic      = request.getTopic();
            if (!isValidTopic(topic)) {
                return createConsumeErrorResponse("Invalid topic name: " + topic);
            }
            int maxMessages   = request.getMaxMessages();
            long timeoutMs    = request.getTimeoutMs();

            List<StoredMessage> messages;

            // Group-aware consumption: broker coordinates offset dispatch
            if (request.hasConsumerGroup() && request.hasConsumerId() && groupCoordinator != null) {
                if (raftNode != null && !raftNode.isLeader()) {
                    String leaderAddr = raftNode.getLeaderAddress();
                    return createConsumeErrorResponse("NOT_LEADER:" +
                            (leaderAddr != null ? leaderAddr : "UNKNOWN"));
                }
                String group = request.getConsumerGroup();
                String consumerId = request.getConsumerId();
                if (request.hasLeaseOnly() && request.getLeaseOnly()) {
                    // The client will fetch the bytes itself (possibly from a follower): grant just the lease.
                    // A null grant means the range cannot be worked out from local files; serve it the usual way.
                    ConsumerGroupCoordinator.RangeGrant grant =
                            groupCoordinator.acquireRange(group, topic, consumerId, maxMessages, timeoutMs);
                    if (grant != null) {
                        ConsumeResponse.Builder lease = ConsumeResponse.newBuilder().setSuccess(true);
                        if (!grant.isEmpty()) {
                            lease.setLeaseFrom(grant.from()).setLeaseTo(grant.toExclusive()).setLeaseCount(grant.count());
                        }
                        BrokerMetrics.get().recordRequest("consume", true,
                                System.nanoTime() - startNanos, 0, grant.count());
                        return MessageEnvelope.newBuilder()
                                .setType(MessageType.CONSUME_RESPONSE)
                                .setPayload(lease.build().toByteString())
                                .build();
                    }
                }
                messages = groupCoordinator.acquireMessages(group, topic, consumerId, maxMessages, timeoutMs);
                logger.debug("Group-consume {} messages: group={}, consumer={}, topic={}",
                        messages.size(), group, consumerId, topic);
            } else {
                // Single mode: client-driven offset consumption
                long fromOffset = request.getFromOffset();
                messages = (timeoutMs > 0)
                        ? messageStore.waitForMessages(topic, fromOffset, maxMessages, timeoutMs)
                        : messageStore.getMessages(topic, fromOffset, maxMessages);
                if (request.hasToOffset()) {
                    // Fetching a leased range: never return anything past its end.
                    long toOffset = request.getToOffset();
                    messages = messages.stream().filter(m -> m.getOffset() < toOffset).toList();
                }
                logger.debug("Consumed {} messages: topic={}, fromOffset={}, longPoll={}",
                        messages.size(), topic, fromOffset, timeoutMs > 0);
            }

            ConsumeResponse response = ConsumeResponse.newBuilder()
                    .setSuccess(true)
                    .addAllMessages(messages)
                    .build();

            BrokerMetrics.get().recordRequest("consume", true,
                System.nanoTime() - startNanos, estimatePayloadBytes(messages), messages.size());

            return MessageEnvelope.newBuilder()
                    .setType(MessageType.CONSUME_RESPONSE)
                    .setPayload(response.toByteString())
                    .build();

        } catch (Exception e) {
            logger.error("Error processing consume request", e);
            BrokerMetrics.get().recordRequest("consume", false,
                System.nanoTime() - startNanos, 0, 0);
            return createConsumeErrorResponse(e.getMessage());
        }
    }

    private MessageEnvelope createProduceErrorResponse(String errorMessage, ErrorCode errorCode) {
        ProduceResponse response = ProduceResponse.newBuilder()
                .setSuccess(false)
                .setErrorMessage(errorMessage != null ? errorMessage : "Unknown error")
                .setErrorCode(errorCode)
                .build();

        return MessageEnvelope.newBuilder()
                .setType(MessageType.PRODUCE_RESPONSE)
                .setPayload(response.toByteString())
                .build();
    }

    private MessageEnvelope createConsumeErrorResponse(String errorMessage) {
        ConsumeResponse response = ConsumeResponse.newBuilder()
                .setSuccess(false)
                .setErrorMessage(errorMessage != null ? errorMessage : "Unknown error")
                .build();

        return MessageEnvelope.newBuilder()
                .setType(MessageType.CONSUME_RESPONSE)
                .setPayload(response.toByteString())
                .build();
    }

    private MessageEnvelope createCommitOffsetErrorResponse(String errorMessage) {
        CommitOffsetResponse response = CommitOffsetResponse.newBuilder()
                .setSuccess(false)
                .setErrorMessage(errorMessage != null ? errorMessage : "Unknown error")
                .build();

        return MessageEnvelope.newBuilder()
                .setType(MessageType.COMMIT_OFFSET_RESPONSE)
                .setPayload(response.toByteString())
                .build();
    }

    private MessageEnvelope createFetchOffsetErrorResponse(String errorMessage) {
        FetchOffsetResponse response = FetchOffsetResponse.newBuilder()
                .setSuccess(false)
                .setOffset(-1)
                .setErrorMessage(errorMessage != null ? errorMessage : "Unknown error")
                .build();

        return MessageEnvelope.newBuilder()
                .setType(MessageType.FETCH_OFFSET_RESPONSE)
                .setPayload(response.toByteString())
                .build();
    }

    private MessageEnvelope handleNackRequest(MessageEnvelope envelope) throws IOException {
        long startNanos = System.nanoTime();
        try {
            NackRequest request = NackRequest.parseFrom(envelope.getPayload());

            String group = request.getConsumerGroup();
            String topic = request.getTopic();
            long offset = request.getOffset();
            String consumerId = request.hasConsumerId() ? request.getConsumerId() : group;
            if (!isValidTopic(topic)) {
                return createNackErrorResponse("Invalid topic name: " + topic);
            }

            if (groupCoordinator == null) {
                BrokerMetrics.get().recordRequest("nack", false,
                        System.nanoTime() - startNanos, 0, 0);
                return createNackErrorResponse("Consumer group coordination not available");
            }

            if (raftNode != null && !raftNode.isLeader()) {
                String leaderAddr = raftNode.getLeaderAddress();
                BrokerMetrics.get().recordRequest("nack", false,
                        System.nanoTime() - startNanos, 0, 0);
                return createNackErrorResponse("NOT_LEADER:" +
                        (leaderAddr != null ? leaderAddr : "UNKNOWN"));
            }

            boolean routedToDlq = groupCoordinator.nackOffset(group, topic, consumerId, offset);

            logger.info("NACK processed: group={}, topic={}, offset={}, routedToDlq={}",
                    group, topic, offset, routedToDlq);

            NackResponse response = NackResponse.newBuilder()
                    .setSuccess(true)
                    .setRoutedToDlq(routedToDlq)
                    .build();

            BrokerMetrics.get().recordRequest("nack", true,
                    System.nanoTime() - startNanos, 0, 0);

            return MessageEnvelope.newBuilder()
                    .setType(MessageType.NACK_RESPONSE)
                    .setPayload(response.toByteString())
                    .build();

        } catch (Exception e) {
            logger.error("Error processing NACK request", e);
            BrokerMetrics.get().recordRequest("nack", false,
                    System.nanoTime() - startNanos, 0, 0);
            return createNackErrorResponse(e.getMessage());
        }
    }

    private MessageEnvelope createNackErrorResponse(String errorMessage) {
        NackResponse response = NackResponse.newBuilder()
                .setSuccess(false)
                .setRoutedToDlq(false)
                .setErrorMessage(errorMessage != null ? errorMessage : "Unknown error")
                .build();

        return MessageEnvelope.newBuilder()
                .setType(MessageType.NACK_RESPONSE)
                .setPayload(response.toByteString())
                .build();
    }

    private CompletableFuture<MessageEnvelope> handleCommitOffsetRequest(MessageEnvelope envelope) {
        long startNanos = System.nanoTime();
        try {
            CommitOffsetRequest request = CommitOffsetRequest.parseFrom(envelope.getPayload());

            String group = request.getConsumerGroup();
            String topic = request.getTopic();
            long offset  = request.getOffset();
            // Offsets are keyed "group/topic"; a topic containing '/' could collide with another group's key.
            if (!isValidTopic(topic)) {
                return CompletableFuture.completedFuture(createCommitOffsetErrorResponse("Invalid topic name: " + topic));
            }

            CompletableFuture<Void> commitFuture = new CompletableFuture<>();

            // A commit that names a consumer belongs to the group protocol and is judged against the leases this
            // leader has granted. Writing it straight to Raft (the old path whenever no consumer held a lease at
            // that moment, e.g. right after a failover) let one consumer move the group's offset past ranges that
            // other consumers were still processing.
            boolean groupCommit = groupCoordinator != null
                    && (request.hasConsumerId() || groupCoordinator.isGroupActive(group, topic));
            if (groupCommit) {
                if (raftNode != null && !raftNode.isLeader()) {
                    String leaderAddr = raftNode.getLeaderAddress();
                    CommitOffsetResponse response = CommitOffsetResponse.newBuilder()
                            .setSuccess(false)
                            .setErrorMessage("NOT_LEADER:" + (leaderAddr != null ? leaderAddr : "UNKNOWN"))
                            .build();
                    return CompletableFuture.completedFuture(MessageEnvelope.newBuilder()
                            .setType(MessageType.COMMIT_OFFSET_RESPONSE)
                            .setPayload(response.toByteString())
                            .build());
                }
                String consumerId = request.hasConsumerId() ? request.getConsumerId() : group;
                commitFuture = groupCoordinator.commitOffset(group, topic, consumerId, offset);
            } else if (raftNode != null) {
                if (!raftNode.isLeader()) {
                    String leaderAddr = raftNode.getLeaderAddress();
                    CommitOffsetResponse response = CommitOffsetResponse.newBuilder()
                            .setSuccess(false)
                            .setErrorMessage("NOT_LEADER:" +
                                    (leaderAddr != null ? leaderAddr : "UNKNOWN"))
                            .build();
                    return CompletableFuture.completedFuture(MessageEnvelope.newBuilder()
                            .setType(MessageType.COMMIT_OFFSET_RESPONSE)
                            .setPayload(response.toByteString())
                            .build());
                }
                commitFuture = raftNode.proposeOffsetCommitAsync(group, topic, offset).thenApply(idx -> null);
            } else {
                offsetManager.commit(group, topic, offset);
                commitFuture.complete(null);
            }

            return commitFuture.thenApply(v -> {
                logger.debug("Committed offset: group={}, topic={}, offset={}", group, topic, offset);

                CommitOffsetResponse response = CommitOffsetResponse.newBuilder()
                        .setSuccess(true)
                        .build();

                BrokerMetrics.get().recordRequest("commit_offset", true,
                    System.nanoTime() - startNanos, 0, 0);

                return MessageEnvelope.newBuilder()
                        .setType(MessageType.COMMIT_OFFSET_RESPONSE)
                        .setPayload(response.toByteString())
                        .build();
            }).exceptionally(e -> {
                Throwable cause = (e instanceof java.util.concurrent.CompletionException && e.getCause() != null) ? e.getCause() : e;
                boolean leaseLost = cause instanceof ConsumerGroupCoordinator.LeaseLostException;
                if (leaseLost) {
                    logger.debug("Rejected commit: {}", cause.getMessage()); // expected after expiry or failover
                } else {
                    logger.error("Error committing offset", e);
                }
                BrokerMetrics.get().recordRequest("commit_offset", false,
                    System.nanoTime() - startNanos, 0, 0);
                String message = leaseLost ? cause.getMessage() : (e.getMessage() != null ? e.getMessage() : "Unknown error");
                CommitOffsetResponse response = CommitOffsetResponse.newBuilder()
                        .setSuccess(false)
                        .setErrorMessage(message)
                        .build();
                return MessageEnvelope.newBuilder()
                        .setType(MessageType.COMMIT_OFFSET_RESPONSE)
                        .setPayload(response.toByteString())
                        .build();
            });

        } catch (Exception e) {
            logger.error("Error committing offset", e);
            BrokerMetrics.get().recordRequest("commit_offset", false,
                System.nanoTime() - startNanos, 0, 0);
            CommitOffsetResponse response = CommitOffsetResponse.newBuilder()
                    .setSuccess(false)
                    .setErrorMessage(e.getMessage() != null ? e.getMessage() : "Unknown error")
                    .build();
            return CompletableFuture.completedFuture(MessageEnvelope.newBuilder()
                    .setType(MessageType.COMMIT_OFFSET_RESPONSE)
                    .setPayload(response.toByteString())
                    .build());
        }
    }

    private MessageEnvelope handleFetchOffsetRequest(MessageEnvelope envelope) throws IOException {
        long startNanos = System.nanoTime();
        try {
            FetchOffsetRequest request = FetchOffsetRequest.parseFrom(envelope.getPayload());

            String group = request.getConsumerGroup();
            String topic = request.getTopic();
            if (!isValidTopic(topic)) {
                return createFetchOffsetErrorResponse("Invalid topic name: " + topic);
            }
            long offset  = offsetManager.fetch(group, topic);

            logger.debug("Fetched offset: group={}, topic={}, offset={}", group, topic, offset);

            FetchOffsetResponse response = FetchOffsetResponse.newBuilder()
                    .setSuccess(true)
                    .setOffset(offset)
                    .build();

            BrokerMetrics.get().recordRequest("fetch_offset", true,
                System.nanoTime() - startNanos, 0, 0);

            return MessageEnvelope.newBuilder()
                    .setType(MessageType.FETCH_OFFSET_RESPONSE)
                    .setPayload(response.toByteString())
                    .build();

        } catch (Exception e) {
            logger.error("Error fetching offset", e);
            BrokerMetrics.get().recordRequest("fetch_offset", false,
                System.nanoTime() - startNanos, 0, 0);
            FetchOffsetResponse response = FetchOffsetResponse.newBuilder()
                    .setSuccess(false)
                    .setOffset(-1)
                    .setErrorMessage(e.getMessage() != null ? e.getMessage() : "Unknown error")
                    .build();
            return MessageEnvelope.newBuilder()
                    .setType(MessageType.FETCH_OFFSET_RESPONSE)
                    .setPayload(response.toByteString())
                    .build();
        }
    }

    private MessageEnvelope handleSearchOffsetByTimeRequest(MessageEnvelope envelope) throws IOException {
        long startNanos = System.nanoTime();
        try {
            SearchOffsetByTimeRequest request = SearchOffsetByTimeRequest.parseFrom(envelope.getPayload());
            long offset = messageStore.findOffsetByTimestamp(request.getTopic(), request.getTimestamp());
            
            SearchOffsetByTimeResponse response = SearchOffsetByTimeResponse.newBuilder()
                    .setSuccess(true)
                    .setOffset(offset)
                    .build();
                    
            BrokerMetrics.get().recordRequest("search_offset_by_time", true,
                System.nanoTime() - startNanos, envelope.getSerializedSize(), response.getSerializedSize());
                    
            return MessageEnvelope.newBuilder()
                    .setType(MessageType.SEARCH_OFFSET_BY_TIME_RESPONSE)
                    .setPayload(response.toByteString())
                    .build();
        } catch (Exception e) {
            logger.error("Error handling SEARCH_OFFSET_BY_TIME request", e);
            BrokerMetrics.get().recordRequest("search_offset_by_time", false,
                System.nanoTime() - startNanos, envelope.getSerializedSize(), 0);
            
            SearchOffsetByTimeResponse response = SearchOffsetByTimeResponse.newBuilder()
                    .setSuccess(false)
                    .setOffset(-1)
                    .setErrorMessage(e.getMessage() != null ? e.getMessage() : "Unknown error")
                    .build();
            return MessageEnvelope.newBuilder()
                    .setType(MessageType.SEARCH_OFFSET_BY_TIME_RESPONSE)
                    .setPayload(response.toByteString())
                    .build();
        }
    }

    @Deprecated
    private MessageEnvelope createErrorResponse(String errorMessage) {
        return createErrorResponse(errorMessage, MessageType.PRODUCE_RESPONSE);
    }

    private MessageEnvelope createErrorResponse(String errorMessage, MessageType messageType) {
        return switch (messageType) {
            case REQUEST_VOTE_RESPONSE -> createRequestVoteErrorResponse();
            case PRE_VOTE_RESPONSE -> createPreVoteErrorResponse();
            case APPEND_ENTRIES_RESPONSE -> createAppendEntriesErrorResponse();
            case PRODUCE_RESPONSE -> createProduceErrorResponse(errorMessage, ErrorCode.UNKNOWN_ERROR);
            case CONSUME_RESPONSE -> createConsumeErrorResponse(errorMessage);
            case COMMIT_OFFSET_RESPONSE -> createCommitOffsetErrorResponse(errorMessage);
            case FETCH_OFFSET_RESPONSE -> createFetchOffsetErrorResponse(errorMessage);
            case NACK_RESPONSE -> createNackErrorResponse(errorMessage);
            case ATOMIC_PRODUCE_RESPONSE -> createAtomicProduceErrorResponse(errorMessage, ErrorCode.UNKNOWN_ERROR);
            default -> createProduceErrorResponse(errorMessage, ErrorCode.UNKNOWN_ERROR);
        };
    }

    private MessageEnvelope createRequestVoteErrorResponse() {
        RequestVoteResponse response = RequestVoteResponse.newBuilder()
                .setTerm(0)
                .setVoteGranted(false)
                .build();

        return MessageEnvelope.newBuilder()
                .setType(MessageType.REQUEST_VOTE_RESPONSE)
                .setPayload(response.toByteString())
                .build();
    }

    private MessageEnvelope createAppendEntriesErrorResponse() {
        AppendEntriesResponse response = AppendEntriesResponse.newBuilder()
                .setTerm(0)
                .setSuccess(false)
                .setMatchIndex(0)
                .build();

        return MessageEnvelope.newBuilder()
                .setType(MessageType.APPEND_ENTRIES_RESPONSE)
                .setPayload(response.toByteString())
                .build();
    }



    private MessageEnvelope createPreVoteErrorResponse() {
        PreVoteResponse response = PreVoteResponse.newBuilder()
                .setTerm(0)
                .setVoteGranted(false)
                .build();

        return MessageEnvelope.newBuilder()
                .setType(MessageType.PRE_VOTE_RESPONSE)
                .setPayload(response.toByteString())
                .build();
    }

    private CompletableFuture<MessageEnvelope> handleRequestVoteRequest(MessageEnvelope envelope) {
        long startNanos = System.nanoTime();
        if (raftNode == null) {
            BrokerMetrics.get().recordRaftRpc("request_vote", false,
                    System.nanoTime() - startNanos);
            return CompletableFuture.completedFuture(createRequestVoteErrorResponse());
        }
        
        return CompletableFuture.supplyAsync(() -> {
            try {
                RequestVoteRequest request = RequestVoteRequest.parseFrom(envelope.getPayload());
                RequestVoteResponse response = raftNode.handleRequestVote(request);

                BrokerMetrics.get().recordRaftRpc("request_vote", true,
                        System.nanoTime() - startNanos);

                return MessageEnvelope.newBuilder()
                        .setType(MessageType.REQUEST_VOTE_RESPONSE)
                        .setPayload(response.toByteString())
                        .build();
            } catch (Exception e) {
                logger.error("RequestVote handler failed: {}", e.getMessage());
                BrokerMetrics.get().recordRaftRpc("request_vote", false,
                        System.nanoTime() - startNanos);
                return createRequestVoteErrorResponse();
            }
        }, rpcExecutor);
    }

    private CompletableFuture<MessageEnvelope> handlePreVoteRequest(MessageEnvelope envelope) {
        long startNanos = System.nanoTime();
        if (raftNode == null) {
            BrokerMetrics.get().recordRaftRpc("pre_vote", false,
                    System.nanoTime() - startNanos);
            return CompletableFuture.completedFuture(createPreVoteErrorResponse());
        }
        
        return CompletableFuture.supplyAsync(() -> {
            try {
                PreVoteRequest request = PreVoteRequest.parseFrom(envelope.getPayload());
                PreVoteResponse response = raftNode.handlePreVote(request);

                BrokerMetrics.get().recordRaftRpc("pre_vote", true,
                        System.nanoTime() - startNanos);

                return MessageEnvelope.newBuilder()
                        .setType(MessageType.PRE_VOTE_RESPONSE)
                        .setPayload(response.toByteString())
                        .build();
            } catch (Exception e) {
                logger.error("PreVote handler failed: {}", e.getMessage());
                BrokerMetrics.get().recordRaftRpc("pre_vote", false,
                        System.nanoTime() - startNanos);
                return createPreVoteErrorResponse();
            }
        }, rpcExecutor);
    }

    private CompletableFuture<MessageEnvelope> handleAppendEntriesRequest(MessageEnvelope envelope) {
        long startNanos = System.nanoTime();
        if (raftNode == null) {
            BrokerMetrics.get().recordRaftRpc("append_entries", false,
                    System.nanoTime() - startNanos);
            return CompletableFuture.completedFuture(createAppendEntriesErrorResponse());
        }

        return CompletableFuture.supplyAsync(() -> {
            try {
                AppendEntriesRequest request = AppendEntriesRequest.parseFrom(envelope.getPayload());
                AppendEntriesResponse response = raftNode.handleAppendEntries(request);

                BrokerMetrics.get().recordRaftRpc("append_entries", response.getSuccess(),
                        System.nanoTime() - startNanos);

                return MessageEnvelope.newBuilder()
                        .setType(MessageType.APPEND_ENTRIES_RESPONSE)
                        .setPayload(response.toByteString())
                        .build();
            } catch (Exception e) {
                logger.error("AppendEntries handler failed: {}", e.getMessage());
                BrokerMetrics.get().recordRaftRpc("append_entries", false,
                        System.nanoTime() - startNanos);
                return createAppendEntriesErrorResponse();
            }
        }, rpcExecutor);
    }

    private CompletableFuture<MessageEnvelope> handleRequestTopicOffsetsRequest(MessageEnvelope envelope) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                RequestTopicOffsetsRequest request = RequestTopicOffsetsRequest.parseFrom(envelope.getPayload());
                java.util.Map<String, Long> offsets = messageStore.getTopicMaxOffsets();
                
                logger.info("Follower generating topic offsets for Tier 2 Incremental Sync ({} topics found)", offsets.size());
                
                RequestTopicOffsetsResponse response = RequestTopicOffsetsResponse.newBuilder()
                        .setTerm(raftNode != null ? raftNode.getCurrentTerm() : 0)
                        .putAllTopicOffsets(offsets)
                        .build();
                        
                return MessageEnvelope.newBuilder()
                        .setType(MessageType.REQUEST_TOPIC_OFFSETS_RESPONSE)
                        .setPayload(response.toByteString())
                        .build();
            } catch (Exception e) {
                logger.error("Error handling request topic offsets", e);
                return createErrorResponse(e.getMessage());
            }
        }, rpcExecutor);
    }

    private CompletableFuture<MessageEnvelope> handleIncrementalSnapshotChunk(MessageEnvelope envelope) {
        return CompletableFuture.supplyAsync(() -> {
            boolean success = false;
            try {
                IncrementalSnapshotChunk request = IncrementalSnapshotChunk.parseFrom(envelope.getPayload());
                if (raftNode != null) {
                    success = raftNode.handleIncrementalSnapshotChunk(request).getSuccess();
                }
            } catch (Exception e) {
                logger.error("Error handling chunk", e);
            }
            IncrementalSnapshotChunkResponse response = IncrementalSnapshotChunkResponse.newBuilder()
                    .setTerm(raftNode != null ? raftNode.getCurrentTerm() : 0)
                    .setSuccess(success)
                    .build();
                    
            return MessageEnvelope.newBuilder()
                    .setType(MessageType.INCREMENTAL_SNAPSHOT_CHUNK_RESPONSE)
                    .setPayload(response.toByteString())
                    .build();
        }, rpcExecutor);
    }

    private CompletableFuture<MessageEnvelope> handleIncrementalSnapshotDoneRequest(MessageEnvelope envelope) {
        return CompletableFuture.supplyAsync(() -> {
            boolean success = false;
            try {
                IncrementalSnapshotDoneRequest request = IncrementalSnapshotDoneRequest.parseFrom(envelope.getPayload());
                if (raftNode != null) {
                    success = raftNode.handleIncrementalSnapshotDone(request).getSuccess();
                }
            } catch (Exception e) {
                logger.error("Error handling snapshot done", e);
            }
            IncrementalSnapshotDoneResponse response = IncrementalSnapshotDoneResponse.newBuilder()
                    .setTerm(raftNode != null ? raftNode.getCurrentTerm() : 0)
                    .setSuccess(success)
                    .build();
                    
            return MessageEnvelope.newBuilder()
                    .setType(MessageType.INCREMENTAL_SNAPSHOT_DONE_RESPONSE)
                    .setPayload(response.toByteString())
                    .build();
        }, rpcExecutor);
    }

    private static long estimatePayloadBytes(java.util.List<StoredMessage> messages) {
        long total = 0;
        for (StoredMessage message : messages) {
            total += message.getPayload().size();
        }
        return total;
    }
}
