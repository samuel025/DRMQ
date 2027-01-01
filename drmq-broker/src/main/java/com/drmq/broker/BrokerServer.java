package com.drmq.broker;

import com.drmq.broker.persistence.LogManager;
import com.drmq.broker.raft.RaftNode;
import com.drmq.broker.raft.RaftPeer;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import io.netty.util.concurrent.GlobalEventExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;


public class BrokerServer {
    private static final Logger logger = LoggerFactory.getLogger(BrokerServer.class);

    public static final int DEFAULT_PORT = 9092;
    public static final int DEFAULT_THREAD_POOL_SIZE = 100;
    public static final String DEFAULT_DATA_DIR = "./data";

    private final BrokerConfig config;
    private final MessageStore messageStore;
    private final LogManager logManager;
    private final OffsetManager offsetManager;
    private final ConsumerGroupCoordinator groupCoordinator;
    private final RaftNode raftNode;       
    private final List<RaftPeer> raftPeers; 
    private final BrokerMetrics metrics;
    private volatile TelemetryWebSocketServer telemetryServer;
    private AdminHttpServer adminHttpServer;

    private volatile boolean running = false;
    
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private EventExecutorGroup businessGroup;
    private Channel serverChannel;
    private final ChannelGroup activeChannels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
    private final ThreadPoolExecutor rpcExecutor;

    public BrokerServer(BrokerConfig config) throws IOException {
        this.config = config;

        // Automatically recover and activate any pending Tier-2 snapshots if the broker crashed during activation
        com.drmq.broker.raft.SnapshotManager.activateSnapshot(Paths.get(config.getDataDir()));

        this.logManager = new LogManager(config);
        this.messageStore = new MessageStore(logManager, config);
        this.offsetManager = new OffsetManager(config.getDataDir());
        this.raftPeers = new ArrayList<>();
        this.metrics = BrokerMetrics.init(config);
        
        int rpcThreadCount = Math.max(4, Runtime.getRuntime().availableProcessors());
        AtomicInteger rpcThreadId = new AtomicInteger(1);
        this.rpcExecutor = new ThreadPoolExecutor(
                rpcThreadCount,
                rpcThreadCount,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(1000),
                r -> {
                    Thread t = new Thread(r, "raft-rpc-handler-" + config.getPort() + "-" + rpcThreadId.getAndIncrement());
                    t.setDaemon(true);
                    return t;
                },
                new ThreadPoolExecutor.AbortPolicy());

        if (config.isClusterMode()) {
            this.raftNode = new RaftNode(
                    config.getNodeId(),
                    config.getAdvertisedHost(),
                    config.getPort(),
                    config.getPeers(),
                    messageStore,
                    offsetManager,
                    Paths.get(config.getDataDir()),
                    config.getRaftCompactThreshold(),
                    config.isRaftFsyncEnabled()
            );

            // Pipeline connection pool size — must match RaftNode.MAX_INFLIGHT_RPCS
            final int APPEND_POOL_SIZE = 4;
            final com.drmq.protocol.security.ConnectionSecurity peerSecurity = config.outboundSecurity();

            for (BrokerConfig.PeerAddress peer : config.getPeers()) {
                RaftPeer raftPeer = new RaftPeer(peer, peerSecurity);
                raftPeers.add(raftPeer);
                raftNode.registerVoteHandler(peer.id(), raftPeer::sendRequestVote);
                raftNode.registerPreVoteHandler(peer.id(), raftPeer::sendPreVote);
                raftNode.registerRequestTopicOffsetsHandler(peer.id(), raftPeer::sendRequestTopicOffsets);
                raftNode.registerIncrementalSnapshotChunkHandler(peer.id(), raftPeer::sendIncrementalSnapshotChunk);
                raftNode.registerIncrementalSnapshotDoneHandler(peer.id(), raftPeer::sendIncrementalSnapshotDone);
                raftNode.registerHeartbeatHandler(peer.id(), raftPeer::sendAppendEntries);
                for (int i = 0; i < APPEND_POOL_SIZE; i++) {
                    RaftPeer appendPeer = new RaftPeer(peer, peerSecurity);
                    raftPeers.add(appendPeer); 
                    raftNode.registerAppendHandler(peer.id(), appendPeer::sendAppendEntries);
                }
            }

            logger.info("Cluster mode: nodeId={}, peers={}", config.getNodeId(), config.getPeers());
            if (!config.isPeerAuthEnabled()) {
                logger.warn("No --peer-token / DRMQ_PEER_TOKEN set: Raft RPCs are accepted from any connection that passes client authentication, so a client can act as a peer");
            }
        } else {
            this.raftNode = null;
            messageStore.standaloneDedup();
            logger.info("Single-node mode (no Raft)");
        }

        this.groupCoordinator = new ConsumerGroupCoordinator(messageStore, offsetManager,
                raftNode, ConsumerGroupCoordinator.DEFAULT_LEASE_TIMEOUT_MS,
                config.getMaxDeliveries(), config.getDlqTopicPrefix());

        metrics.registerBroker(activeChannels::size, messageStore, offsetManager, logManager, raftNode);
    }

    public BrokerServer(int port, int threadPoolSize, String dataDir) throws IOException {
        this(new BrokerConfig(port, dataDir));
    }

    public BrokerServer(int port, int threadPoolSize) throws IOException {
        this(port, threadPoolSize, DEFAULT_DATA_DIR);
    }

    public BrokerServer() throws IOException {
        this(DEFAULT_PORT, DEFAULT_THREAD_POOL_SIZE);
    }

    /** Open connections by what they do ("producer", "consumer", "peer"); connections that have not sent anything yet are not counted. */
    public java.util.Map<String, Integer> getConnectionCountsByRole() {
        java.util.Map<String, Integer> counts = new java.util.HashMap<>();
        if (activeChannels != null) {
            for (io.netty.channel.Channel ch : activeChannels) {
                String role = ch.attr(ClientHandler.ROLE).get();
                if (role != null) counts.merge(role, 1, Integer::sum);
            }
        }
        return counts;
    }

    public int getActiveChannelsCount() {
        return activeChannels != null ? activeChannels.size() : 0;
    }

    /**
     * Starts the dashboard WebSocket server. A failed bind (the port is still held, for example) is retried in the
     * background instead of leaving the broker running with no telemetry, which the dashboard shows as a dead broker.
     */
    private void startTelemetryServer(int wsPort) {
        Thread starter = new Thread(() -> {
            final int attempts = 30;
            for (int attempt = 1; attempt <= attempts && !shutdownStarted.get(); attempt++) {
                TelemetryWebSocketServer candidate = new TelemetryWebSocketServer(wsPort, this);
                telemetryServer = candidate;
                candidate.start();
                if (candidate.awaitStarted(5_000)) {
                    if (shutdownStarted.get()) candidate.shutdown();
                    return;
                }
                logger.warn("Telemetry WebSocket server could not bind port {} (attempt {}/{}); retrying", wsPort, attempt, attempts);
                candidate.shutdown();
                try {
                    Thread.sleep(2_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            if (!shutdownStarted.get()) {
                logger.error("Telemetry WebSocket server could NOT bind port {} after {} attempts; the dashboard will show this broker as down", wsPort, attempts);
            }
        }, "telemetry-starter");
        starter.setDaemon(true);
        starter.start();
    }

    public void start() throws IOException {
        try {
            messageStore.recover();
        } catch (IOException e) {
            logger.error("Failed to recover message store: {}", e.getMessage());
            throw e;
        }

        metrics.start();

        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();
        businessGroup = new DefaultEventExecutorGroup(DEFAULT_THREAD_POOL_SIZE);

        final io.netty.handler.ssl.SslContext sslContext;
        try {
            sslContext = config.isTlsEnabled()
                    ? io.netty.handler.ssl.SslContextBuilder
                            .forServer(new java.io.File(config.getTlsCertFile()), new java.io.File(config.getTlsKeyFile()))
                            .protocols("TLSv1.3", "TLSv1.2")
                            .build()
                    : null;
        } catch (javax.net.ssl.SSLException e) {
            throw new IOException("Could not load the TLS certificate or key: " + e.getMessage(), e);
        }
        if (sslContext != null) {
            logger.info("TLS enabled (certificate {})", config.getTlsCertFile());
        }
        if (config.isAuthEnabled()) {
            logger.info("Authentication enabled: clients and peers must present the shared token");
        }

        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
             .channel(NioServerSocketChannel.class)
             .childOption(ChannelOption.SO_KEEPALIVE, true)
             .childOption(ChannelOption.TCP_NODELAY, true)
             .childHandler(new ChannelInitializer<SocketChannel>() {
                 @Override
                 public void initChannel(SocketChannel ch) {
                     ChannelPipeline p = ch.pipeline();
                     if (sslContext != null) {
                         p.addLast(sslContext.newHandler(ch.alloc()));
                     }
                     p.addLast(new LengthFieldBasedFrameDecoder(256 * 1024 * 1024, 0, 4, 0, 4));
                     p.addLast(new LengthFieldPrepender(4));
                     p.addLast(businessGroup, "clientHandler", new ClientHandler(messageStore, offsetManager, raftNode, activeChannels, groupCoordinator, rpcExecutor, config.getAuthToken(), config.getPeerToken()));
                 }
             });

            ChannelFuture f = b.bind(config.getPort()).sync();
            serverChannel = f.channel();
            running = true;

            if (raftNode != null) {
                raftNode.start();
            }
            int wsPort = config.getWsPort();
            startTelemetryServer(wsPort);

            int adminPort = config.getPort() + 300;
            adminHttpServer = new AdminHttpServer(adminPort, messageStore, offsetManager, groupCoordinator, config.getAuthToken());
            adminHttpServer.start();

            logger.info("DRMQ Broker started on port {} with data directory {}",
                    config.getPort(), config.getDataDir());

            serverChannel.closeFuture().sync();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            shutdown();
        }
    }

    public void startAsync() {
        Thread serverThread = new Thread(() -> {
            try {
                start();
            } catch (Exception e) {
                logger.error("Broker server error", e);
            }
        }, "broker-server");
        serverThread.setDaemon(true);
        serverThread.start();

        while (!running && serverThread.isAlive()) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private final java.util.concurrent.atomic.AtomicBoolean shutdownStarted = new java.util.concurrent.atomic.AtomicBoolean(false);

    public void shutdown() {
        if (!shutdownStarted.compareAndSet(false, true)) return;
        logger.info("Shutting down Netty broker...");
        if (raftNode != null) {
            raftNode.stop();
        }
        if (telemetryServer != null) {
            telemetryServer.shutdown();
        }
        if (adminHttpServer != null) {
            adminHttpServer.stop();
        }

        if (activeChannels != null) {
            activeChannels.close().awaitUninterruptibly();
        }

        if (serverChannel != null) {
            serverChannel.close().awaitUninterruptibly();
        }

        if (bossGroup != null) bossGroup.shutdownGracefully();
        if (workerGroup != null) workerGroup.shutdownGracefully();
        if (businessGroup != null) businessGroup.shutdownGracefully();

        try {
            if (bossGroup != null) bossGroup.terminationFuture().await();
            if (workerGroup != null) workerGroup.terminationFuture().await();
            if (businessGroup != null) businessGroup.terminationFuture().await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        if (rpcExecutor != null) {
            rpcExecutor.shutdown();
            try {
                if (!rpcExecutor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS)) {
                    rpcExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                rpcExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        if (raftPeers != null) {
            for (RaftPeer peer : raftPeers) {
                peer.close();
            }
        }

        try {
            if (logManager != null) logManager.close();
        } catch (IOException e) {
            logger.error("Error closing log manager", e);
        }

        try {
            if (offsetManager != null) offsetManager.close();
        } catch (IOException e) {
            logger.error("Error closing offset manager", e);
        }

        if (groupCoordinator != null) {
            groupCoordinator.close();
        }

        logger.info("Broker shutdown complete");
        if (metrics != null) {
            metrics.close();
        }
        running = false;
    }

    public boolean isRunning() { return running; }
    public BrokerConfig getConfig() { return config; }
    public MessageStore getMessageStore() { return messageStore; }
    public int getPort() { return config.getPort(); }
    public int getWsPort() { return config.getWsPort(); }
    public RaftNode getRaftNode() { return raftNode; }

    public static void main(String[] args) {
        BrokerConfig config = BrokerConfig.fromArgs(args);
        try {
            BrokerServer broker = new BrokerServer(config);
            Runtime.getRuntime().addShutdownHook(new Thread(broker::shutdown));
            broker.start();
        } catch (IOException e) {
            logger.error("Failed to start broker", e);
            System.exit(1);
        }
    }

    /** Exposed for tests and tooling that need to inspect committed consumer offsets. */
    public OffsetManager getOffsetManager() {
        return offsetManager;
    }
}
