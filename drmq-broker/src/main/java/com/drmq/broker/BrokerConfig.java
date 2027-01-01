package com.drmq.broker;

import java.io.FileInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * Configuration for a DRMQ broker node, including Raft cluster membership.
 *
 * Usage:
 *   java -jar drmq-broker.jar --id broker1 --port 9092 --peers broker2:9093,broker3:9094 --data-dir ./data-1
 *
 * If no --peers are specified, the broker runs in single-node mode (no Raft).
 */
public class BrokerConfig {
    private final String nodeId;
    private final int port;
    private final String dataDir;
    private final List<PeerAddress> peers;
    private final boolean metricsEnabled;
    private final int metricsPort;
    private final String metricsPath;
    private long logSegmentBytes;
    private long logRetentionMs;
    private final long raftCompactThreshold;
    private final int maxDeliveries;
    private final String dlqTopicPrefix;
    private final String advertisedHost;
    private final int wsPort;
    private final boolean logSegmentFsync;
    private final boolean raftFsyncEnabled;
    private final String s3ArchiveBucket;
    private final String s3ArchiveRegion;
    private final String s3ArchiveEndpoint;
    private long s3TimeoutMs = 120_000;
    private int s3MaxRestoredSegments = 16;
    private String tlsCertFile;
    private String tlsKeyFile;
    private String tlsTrustFile;
    private String authToken;
    private String peerToken;

    public BrokerConfig(String nodeId, int port, String dataDir, List<PeerAddress> peers,
                        boolean metricsEnabled, int metricsPort, String metricsPath,
                        long logSegmentBytes, long logRetentionMs, long raftCompactThreshold,
                        int maxDeliveries, String dlqTopicPrefix) {
        this(nodeId, "localhost", port, (port > 0 ? port + 200 : 9292), dataDir, peers, metricsEnabled, metricsPort, metricsPath,
             logSegmentBytes, logRetentionMs, raftCompactThreshold, maxDeliveries, dlqTopicPrefix, false, true, null, null, null);
    }

    public BrokerConfig(String nodeId, int port, String dataDir, List<PeerAddress> peers,
                        boolean metricsEnabled, int metricsPort, String metricsPath,
                        long logSegmentBytes, long logRetentionMs, long raftCompactThreshold,
                        int maxDeliveries, String dlqTopicPrefix, boolean logSegmentFsync, boolean raftFsyncEnabled,
                        String s3ArchiveBucket, String s3ArchiveRegion, String s3ArchiveEndpoint) {
        this(nodeId, "localhost", port, (port > 0 ? port + 200 : 9292), dataDir, peers, metricsEnabled, metricsPort, metricsPath,
             logSegmentBytes, logRetentionMs, raftCompactThreshold, maxDeliveries, dlqTopicPrefix, logSegmentFsync, raftFsyncEnabled,
             s3ArchiveBucket, s3ArchiveRegion, s3ArchiveEndpoint);
    }

    public BrokerConfig(String nodeId, String advertisedHost, int port, int wsPort, String dataDir, List<PeerAddress> peers,
                        boolean metricsEnabled, int metricsPort, String metricsPath,
                        long logSegmentBytes, long logRetentionMs, long raftCompactThreshold,
                        int maxDeliveries, String dlqTopicPrefix, boolean logSegmentFsync, boolean raftFsyncEnabled,
                        String s3ArchiveBucket, String s3ArchiveRegion, String s3ArchiveEndpoint) {
        this.nodeId = nodeId;
        this.advertisedHost = (advertisedHost != null && !advertisedHost.isBlank()) ? advertisedHost.trim() : "localhost";
        this.port = port;
        this.wsPort = wsPort > 0 ? wsPort : (port > 0 ? port + 200 : 9292);
        this.dataDir = dataDir;
        this.peers = peers != null ? peers : List.of();
        this.metricsEnabled = metricsEnabled;
        this.metricsPort = metricsPort;
        this.metricsPath = metricsPath != null ? metricsPath : "/metrics";
        this.logSegmentBytes = logSegmentBytes;
        this.logRetentionMs = logRetentionMs;
        this.raftCompactThreshold = raftCompactThreshold;
        this.maxDeliveries = maxDeliveries > 0 ? maxDeliveries : 5;
        this.dlqTopicPrefix = dlqTopicPrefix != null ? dlqTopicPrefix : "dlq.";
        this.logSegmentFsync = logSegmentFsync;
        this.raftFsyncEnabled = raftFsyncEnabled;
        this.s3ArchiveBucket = s3ArchiveBucket;
        this.s3ArchiveRegion = (s3ArchiveRegion != null && !s3ArchiveRegion.isBlank()) ? s3ArchiveRegion : "us-east-1";
        this.s3ArchiveEndpoint = s3ArchiveEndpoint;
    }

    public BrokerConfig(String nodeId, int port, String dataDir, List<PeerAddress> peers) {
        this(nodeId, "localhost", port, (port > 0 ? port + 200 : 9292), dataDir, peers, true, 9096, "/metrics", 
             100 * 1024 * 1024L, 7L * 24 * 60 * 60 * 1000, 1000L, 5, "dlq.", false, true, null, null, null);
    }

    /** Single-node config (backward compatible) */
    public BrokerConfig(int port, String dataDir) {
        this("standalone", "localhost", port, (port > 0 ? port + 200 : 9292), dataDir, List.of(), true, 9096, "/metrics",
             100 * 1024 * 1024L, 7L * 24 * 60 * 60 * 1000, 1000L, 5, "dlq.", false, true, null, null, null);
    }

    public String getNodeId() { return nodeId; }
    public String getAdvertisedHost() { return advertisedHost; }
    public int getPort() { return port; }
    public int getWsPort() { return wsPort; }
    public String getDataDir() { return dataDir; }
    public List<PeerAddress> getPeers() { return peers; }
    public boolean isMetricsEnabled() { return metricsEnabled; }
    public int getMetricsPort() { return metricsPort; }
    public String getMetricsPath() { return metricsPath; }
    public long getLogSegmentBytes() { return logSegmentBytes; }
    public long getLogRetentionMs() { return logRetentionMs; }
    public long getRaftCompactThreshold() { return raftCompactThreshold; }
    public int getMaxDeliveries() { return maxDeliveries; }
    public String getDlqTopicPrefix() { return dlqTopicPrefix; }
    public boolean isLogSegmentFsync() { return logSegmentFsync; }
    public boolean isRaftFsyncEnabled() { return raftFsyncEnabled; }
    public String getS3ArchiveBucket() { return s3ArchiveBucket; }
    public String getS3ArchiveRegion() { return s3ArchiveRegion; }
    public String getS3ArchiveEndpoint() { return s3ArchiveEndpoint; }

    /** PEM certificate chain this broker presents to clients and peers; null means plain TCP. */
    public String getTlsCertFile() { return tlsCertFile; }
    /** PKCS#8 PEM private key for {@link #getTlsCertFile()}. */
    public String getTlsKeyFile() { return tlsKeyFile; }
    /** PEM file of certificates this broker trusts when it connects to peers; null uses the JVM's default trust. */
    public String getTlsTrustFile() { return tlsTrustFile; }
    /** Shared secret every client and peer must present first; null or empty means no authentication. */
    public String getAuthToken() { return authToken; }

    public String getPeerToken() { return peerToken; }

    public boolean isPeerAuthEnabled() { return peerToken != null; }

    public boolean isTlsEnabled() { return tlsCertFile != null; }
    public boolean isAuthEnabled() { return authToken != null && !authToken.isEmpty(); }

    public void setTls(String certFile, String keyFile, String trustFile) {
        if ((certFile == null) != (keyFile == null)) {
            throw new IllegalArgumentException("--tls-cert and --tls-key must be given together");
        }
        if (certFile == null && trustFile != null) {
            throw new IllegalArgumentException("--tls-trust-cert needs TLS to be enabled with --tls-cert and --tls-key");
        }
        this.tlsCertFile = certFile;
        this.tlsKeyFile = keyFile;
        this.tlsTrustFile = trustFile;
    }

    public void setAuthToken(String authToken) {
        this.authToken = (authToken == null || authToken.isEmpty()) ? null : authToken;
    }

    public void setPeerToken(String peerToken) {
        this.peerToken = (peerToken == null || peerToken.isEmpty()) ? null : peerToken;
    }

    /** How this broker connects to its Raft peers: with TLS when configured, and the peer token (else the shared token). */
    public com.drmq.protocol.security.ConnectionSecurity outboundSecurity() throws java.io.IOException {
        String token = peerToken != null ? peerToken : authToken;
        if (!isTlsEnabled()) {
            return com.drmq.protocol.security.ConnectionSecurity.of(null, token);
        }
        return tlsTrustFile != null
                ? com.drmq.protocol.security.ConnectionSecurity.tlsTrusting(java.nio.file.Path.of(tlsTrustFile), token)
                : com.drmq.protocol.security.ConnectionSecurity.tlsWithDefaultTrust(token);
    }

    /** Upper bound for one S3 request (upload, download or listing). */
    public long getS3TimeoutMs() { return s3TimeoutMs; }

    public void setS3TimeoutMs(long s3TimeoutMs) {
        if (s3TimeoutMs <= 0) {
            throw new IllegalArgumentException("s3TimeoutMs must be positive");
        }
        this.s3TimeoutMs = s3TimeoutMs;
    }

    /** How many segments fetched back from the archive are kept on local disk before the oldest are dropped. */
    public int getS3MaxRestoredSegments() { return s3MaxRestoredSegments; }

    public void setS3MaxRestoredSegments(int s3MaxRestoredSegments) {
        if (s3MaxRestoredSegments <= 0) {
            throw new IllegalArgumentException("s3MaxRestoredSegments must be positive");
        }
        this.s3MaxRestoredSegments = s3MaxRestoredSegments;
    }

    public void setLogSegmentBytes(long logSegmentBytes) {
        if (logSegmentBytes <= 0) {
            throw new IllegalArgumentException("logSegmentBytes must be positive");
        }
        this.logSegmentBytes = logSegmentBytes;
    }

    public void setLogRetentionMs(long logRetentionMs) {
        if (logRetentionMs <= 0) {
            throw new IllegalArgumentException("logRetentionMs must be positive");
        }
        this.logRetentionMs = logRetentionMs;
    }

    /** True if this broker is part of a Raft cluster */
    public boolean isClusterMode() {
        return !peers.isEmpty();
    }

    /**
     * Parse CLI arguments into a BrokerConfig.
     *
     * Supported args:
     *   --id <nodeId>
     *   --port <port>
     *   --data-dir <path>
     *   --peers <id:host:port,id:host:port,...>
     *   --metrics-enabled <true|false>
     *   --metrics-disabled
     *   --metrics-port <port>
     *   --metrics-path </metrics>
     *   --log-segment-bytes <bytes>
     *   --log-retention-ms <ms>
     *   --raft-compact-threshold <count>
     *   --max-deliveries <count>
     *   --dlq-topic-prefix <prefix>
     *   --s3-archive-bucket <bucket>
     *   --s3-archive-region <region>
     *   --s3-archive-endpoint <url>
     *   --s3-timeout-ms <ms>              (default 120000)
     *   --s3-max-restored-segments <n>    (default 16)
     *   --tls-cert <pem>                  certificate chain; enables TLS (needs --tls-key)
     *   --tls-key <pem>                   PKCS#8 private key
     *   --tls-trust-cert <pem>            certificates trusted when connecting to peers (default: the JVM's)
     *   --auth-token <secret>             shared secret required from every client and peer
     *                                     (or the DRMQ_AUTH_TOKEN environment variable)
     *   --peer-token <secret>             separate secret that only the cluster's brokers know; when set, Raft RPCs are
     *                                     accepted only on connections that presented it, so a client holding the
     *                                     client token cannot act as a peer (or the DRMQ_PEER_TOKEN environment variable)
     */
    public static BrokerConfig fromArgs(String[] args) {
        String nodeId = "standalone";
        String advertisedHost = "localhost";
        int port = BrokerServer.DEFAULT_PORT;
        int wsPort = 0;
        String dataDir = BrokerServer.DEFAULT_DATA_DIR;
        List<PeerAddress> peers = new ArrayList<>();
        boolean metricsEnabled = true;
        int metricsPort = 9096;
        String metricsPath = "/metrics";
        long logSegmentBytes = 100 * 1024 * 1024L; // 100MB
        long logRetentionMs = 7L * 24 * 60 * 60 * 1000; // 7 days
        long raftCompactThreshold = 10000L; 
        int maxDeliveries = 5;
        String dlqTopicPrefix = "dlq.";
        boolean logSegmentFsync = false;
        boolean raftFsyncEnabled = true;
        String s3ArchiveBucket = null;
        String s3ArchiveRegion = "us-east-1";
        String s3ArchiveEndpoint = null;
        long s3TimeoutMs = 120_000;
        int s3MaxRestoredSegments = 16;
        String tlsCert = null;
        String tlsKey = null;
        String tlsTrust = null;
        String authToken = System.getenv("DRMQ_AUTH_TOKEN");
        String peerToken = System.getenv("DRMQ_PEER_TOKEN");

        String configFilePath = null;
        for (int i = 0; i < args.length; i++) {
            if ("--config".equals(args[i]) && i + 1 < args.length) {
                configFilePath = args[i + 1];
                break;
            }
        }

        if (configFilePath != null) {
            Properties props = new Properties();
            try (FileInputStream fis = new FileInputStream(configFilePath)) {
                props.load(fis);
            } catch (IOException e) {
                throw new RuntimeException("Failed to load config file: " + configFilePath, e);
            }
            if (props.containsKey("node.id")) nodeId = props.getProperty("node.id");
            if (props.containsKey("host")) advertisedHost = props.getProperty("host");
            if (props.containsKey("advertised.host")) advertisedHost = props.getProperty("advertised.host");
            if (props.containsKey("port")) port = Integer.parseInt(props.getProperty("port"));
            if (props.containsKey("ws.port")) wsPort = Integer.parseInt(props.getProperty("ws.port"));
            if (props.containsKey("data.dir")) dataDir = props.getProperty("data.dir");
            if (props.containsKey("peers")) {
                for (String peerStr : props.getProperty("peers").split(",")) {
                    if (!peerStr.isBlank()) peers.add(PeerAddress.parse(peerStr.trim()));
                }
            }
            if (props.containsKey("metrics.enabled")) metricsEnabled = Boolean.parseBoolean(props.getProperty("metrics.enabled"));
            if (props.containsKey("metrics.port")) metricsPort = Integer.parseInt(props.getProperty("metrics.port"));
            if (props.containsKey("metrics.path")) metricsPath = props.getProperty("metrics.path");
            if (props.containsKey("log.segment.bytes")) logSegmentBytes = Long.parseLong(props.getProperty("log.segment.bytes"));
            if (props.containsKey("log.retention.ms")) logRetentionMs = Long.parseLong(props.getProperty("log.retention.ms"));
            if (props.containsKey("raft.compact.threshold")) raftCompactThreshold = Long.parseLong(props.getProperty("raft.compact.threshold"));
            if (props.containsKey("max.deliveries")) maxDeliveries = Integer.parseInt(props.getProperty("max.deliveries"));
            if (props.containsKey("dlq.topic.prefix")) dlqTopicPrefix = props.getProperty("dlq.topic.prefix");
            if (props.containsKey("log.segment.fsync")) logSegmentFsync = Boolean.parseBoolean(props.getProperty("log.segment.fsync"));
            if (props.containsKey("raft.fsync.enabled")) raftFsyncEnabled = Boolean.parseBoolean(props.getProperty("raft.fsync.enabled"));
            if (props.containsKey("s3.archive.bucket")) s3ArchiveBucket = props.getProperty("s3.archive.bucket");
            if (props.containsKey("s3.archive.region")) s3ArchiveRegion = props.getProperty("s3.archive.region");
            if (props.containsKey("s3.archive.endpoint")) s3ArchiveEndpoint = props.getProperty("s3.archive.endpoint");
            if (props.containsKey("s3.timeout.ms")) s3TimeoutMs = Long.parseLong(props.getProperty("s3.timeout.ms"));
            if (props.containsKey("s3.max.restored.segments")) s3MaxRestoredSegments = Integer.parseInt(props.getProperty("s3.max.restored.segments"));
            if (props.containsKey("tls.cert")) tlsCert = props.getProperty("tls.cert");
            if (props.containsKey("tls.key")) tlsKey = props.getProperty("tls.key");
            if (props.containsKey("tls.trust.cert")) tlsTrust = props.getProperty("tls.trust.cert");
            if (props.containsKey("auth.token")) authToken = props.getProperty("auth.token");
            if (props.containsKey("peer.token")) peerToken = props.getProperty("peer.token");
        }

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--config" -> i++; 
                case "--id", "--node-id" -> nodeId = args[++i];
                case "--host", "--advertised-host" -> advertisedHost = requireValue(args, ++i, args[i - 1]);
                case "--port" -> port = Integer.parseInt(args[++i]);
                case "--ws-port" -> wsPort = parsePortArg(args, ++i, "--ws-port");
                case "--data-dir" -> dataDir = args[++i];
                case "--peers" -> {
                    peers.clear(); 
                    String[] peerStrs = args[++i].split(",");
                    for (String peerStr : peerStrs) {
                        peers.add(PeerAddress.parse(peerStr));
                    }
                }
                case "--metrics-enabled" -> metricsEnabled = parseBooleanArg(args, ++i, "--metrics-enabled");
                case "--metrics-disabled" -> metricsEnabled = false;
                case "--metrics-port" -> metricsPort = parsePortArg(args, ++i, "--metrics-port");
                case "--metrics-path" -> metricsPath = parsePathArg(args, ++i, "--metrics-path");
                case "--log-segment-bytes" -> logSegmentBytes = parseLongArg(args, ++i, "--log-segment-bytes");
                case "--log-retention-ms" -> logRetentionMs = parseLongArg(args, ++i, "--log-retention-ms");
                case "--raft-compact-threshold" -> raftCompactThreshold = parseLongArg(args, ++i, "--raft-compact-threshold");
                case "--max-deliveries" -> maxDeliveries = (int) parseLongArg(args, ++i, "--max-deliveries");
                case "--dlq-topic-prefix" -> dlqTopicPrefix = parsePrefixArg(args, ++i, "--dlq-topic-prefix");
                case "--log-segment-fsync" -> logSegmentFsync = parseBooleanArg(args, ++i, "--log-segment-fsync");
                case "--raft-fsync-enabled" -> raftFsyncEnabled = parseBooleanArg(args, ++i, "--raft-fsync-enabled");
                case "--s3-archive-bucket" -> s3ArchiveBucket = requireValue(args, ++i, "--s3-archive-bucket");
                case "--s3-archive-region" -> s3ArchiveRegion = requireValue(args, ++i, "--s3-archive-region");
                case "--s3-archive-endpoint" -> s3ArchiveEndpoint = requireValue(args, ++i, "--s3-archive-endpoint");
                case "--s3-timeout-ms" -> s3TimeoutMs = parseLongArg(args, ++i, "--s3-timeout-ms");
                case "--s3-max-restored-segments" -> s3MaxRestoredSegments = (int) parseLongArg(args, ++i, "--s3-max-restored-segments");
                case "--tls-cert" -> tlsCert = requireValue(args, ++i, "--tls-cert");
                case "--tls-key" -> tlsKey = requireValue(args, ++i, "--tls-key");
                case "--tls-trust-cert" -> tlsTrust = requireValue(args, ++i, "--tls-trust-cert");
                case "--auth-token" -> authToken = requireValue(args, ++i, "--auth-token");
                case "--peer-token" -> peerToken = requireValue(args, ++i, "--peer-token");
                default -> {
                    if (i == 0) {
                        try {
                            port = Integer.parseInt(args[i]);
                        } catch (NumberFormatException e) {
                            System.err.println("Unknown argument: " + args[i]);
                        }
                    } else if (i == 1) {
                        dataDir = args[i];
                    }
                }
            }
        }

        BrokerConfig config = new BrokerConfig(nodeId, advertisedHost, port, wsPort, dataDir, peers, metricsEnabled, metricsPort, metricsPath,
                                logSegmentBytes, logRetentionMs, raftCompactThreshold,
                                maxDeliveries, dlqTopicPrefix, logSegmentFsync, raftFsyncEnabled, s3ArchiveBucket, s3ArchiveRegion, s3ArchiveEndpoint);
        config.setS3TimeoutMs(s3TimeoutMs);
        config.setS3MaxRestoredSegments(s3MaxRestoredSegments);
        config.setTls(tlsCert, tlsKey, tlsTrust);
        config.setAuthToken(authToken);
        config.setPeerToken(peerToken);
        return config;
    }

    private static boolean parseBooleanArg(String[] args, int index, String flag) {
        String value = requireValue(args, index, flag);
        if ("true".equalsIgnoreCase(value)) {
            return true;
        }
        if ("false".equalsIgnoreCase(value)) {
            return false;
        }
        throw new IllegalArgumentException(flag + " must be true or false, got: " + value);
    }

    private static int parsePortArg(String[] args, int index, String flag) {
        String value = requireValue(args, index, flag);
        try {
            int port = Integer.parseInt(value);
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException(flag + " must be between 1 and 65535, got: " + value);
            }
            return port;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(flag + " must be a valid integer port, got: " + value, e);
        }
    }

    private static long parseLongArg(String[] args, int index, String flag) {
        String value = requireValue(args, index, flag);
        try {
            long parsed = Long.parseLong(value);
            if (parsed <= 0) {
                throw new IllegalArgumentException(flag + " must be positive");
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(flag + " must be a valid long integer, got: " + value, e);
        }
    }

    private static String parsePathArg(String[] args, int index, String flag) {
        String value = requireValue(args, index, flag);
        String normalized = value.trim();
        if (normalized.isBlank()) {
            throw new IllegalArgumentException(flag + " must not be empty");
        }
        if (normalized.chars().anyMatch(Character::isWhitespace)) {
            throw new IllegalArgumentException(flag + " must not contain whitespace: " + value);
        }
        if (!normalized.startsWith("/")) {
            normalized = "/" + normalized;
        }
        if (normalized.length() > 1 && normalized.endsWith("/")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        return normalized;
    }

    private static String parsePrefixArg(String[] args, int index, String flag) {
        String value = requireValue(args, index, flag);
        String normalized = value.trim();
        if (normalized.isBlank()) {
            throw new IllegalArgumentException(flag + " must not be empty or whitespace");
        }
        return normalized;
    }

    private static String requireValue(String[] args, int index, String flag) {
        if (index >= args.length) {
            throw new IllegalArgumentException("Missing value for " + flag);
        }
        return args[index];
    }

    /**
     * Represents a peer broker's address in the cluster.
     * Format: "peerId:host:port" (e.g., "broker2:localhost:9093")
     */
    public record PeerAddress(String id, String host, int port) {
        public static PeerAddress parse(String str) {
            String[] parts = str.split(":");
            if (parts.length == 3) {
                return new PeerAddress(parts[0], parts[1], Integer.parseInt(parts[2]));
            } else if (parts.length == 2) {
                // Legacy format: "host:port" — use host as id
                return new PeerAddress(parts[0], parts[0], Integer.parseInt(parts[1]));
            }
            throw new IllegalArgumentException("Invalid peer format: " + str + 
                    " (expected peerId:host:port or host:port)");
        }

        public String address() {
            return host + ":" + port;
        }

        @Override
        public String toString() {
            return id + "@" + host + ":" + port;
        }
    }
}
