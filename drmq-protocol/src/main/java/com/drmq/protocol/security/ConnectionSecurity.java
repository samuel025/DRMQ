package com.drmq.protocol.security;

import com.drmq.protocol.AuthRequest;
import com.drmq.protocol.AuthResponse;
import com.drmq.protocol.MessageEnvelope;
import com.drmq.protocol.MessageType;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Collection;

/**
 * How a client (or a broker talking to a peer) opens a connection: plain or TLS, and with an optional shared
 * token that is sent as the first message. Shared by the Java clients and the brokers' Raft peer connections.
 */
public final class ConnectionSecurity {

    /** Plain TCP, no authentication: the default. */
    public static final ConnectionSecurity NONE = new ConnectionSecurity(null, null);

    private static final int HANDSHAKE_TIMEOUT_MS = 10_000;

    private final SSLContext sslContext;
    private final String token;

    private ConnectionSecurity(SSLContext sslContext, String token) {
        this.sslContext = sslContext;
        this.token = token;
    }

    /** TLS using the given context (null for plain TCP) and an optional token (null for none). */
    public static ConnectionSecurity of(SSLContext sslContext, String token) {
        if (sslContext == null && (token == null || token.isEmpty())) {
            return NONE;
        }
        return new ConnectionSecurity(sslContext, token == null || token.isEmpty() ? null : token);
    }

    /** TLS that trusts the certificates in a PEM file (a self-signed server certificate or a CA), plus an optional token. */
    public static ConnectionSecurity tlsTrusting(Path trustedCertificatesPem, String token) throws IOException {
        try (InputStream in = Files.newInputStream(trustedCertificatesPem)) {
            Collection<? extends Certificate> certs = CertificateFactory.getInstance("X.509").generateCertificates(in);
            if (certs.isEmpty()) {
                throw new IOException("No certificates found in " + trustedCertificatesPem);
            }
            KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
            store.load(null, null);
            int i = 0;
            for (Certificate cert : certs) {
                store.setCertificateEntry("trusted-" + i++, cert);
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(store);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, tmf.getTrustManagers(), null);
            return of(context, token);
        } catch (GeneralSecurityException e) {
            throw new IOException("Could not load trusted certificates from " + trustedCertificatesPem + ": " + e.getMessage(), e);
        }
    }

    /** TLS that trusts whatever the JVM trusts by default (public CAs), plus an optional token. */
    public static ConnectionSecurity tlsWithDefaultTrust(String token) throws IOException {
        try {
            return of(SSLContext.getDefault(), token);
        } catch (GeneralSecurityException e) {
            throw new IOException("TLS is unavailable: " + e.getMessage(), e);
        }
    }

    public boolean isTlsEnabled() {
        return sslContext != null;
    }

    public boolean hasToken() {
        return token != null;
    }

    /**
     * Connects, upgrades to TLS if configured (the server certificate must be valid for {@code host}), and sends the
     * token if configured. The returned socket is ready for ordinary DRMQ frames.
     */
    public Socket open(String host, int port, int connectTimeoutMs) throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(host, port), connectTimeoutMs);
            if (sslContext != null) {
                SSLSocket tls = (SSLSocket) sslContext.getSocketFactory().createSocket(socket, host, port, true);
                SSLParameters params = tls.getSSLParameters();
                params.setEndpointIdentificationAlgorithm("HTTPS"); // the certificate must match the host name
                tls.setSSLParameters(params);
                tls.setSoTimeout(HANDSHAKE_TIMEOUT_MS);
                tls.startHandshake();
                tls.setSoTimeout(0);
                socket = tls;
            }
            if (token != null) {
                authenticate(socket);
            }
            return socket;
        } catch (IOException | RuntimeException e) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // already failing
            }
            throw e;
        }
    }

    private void authenticate(Socket socket) throws IOException {
        int previousTimeout = socket.getSoTimeout();
        socket.setSoTimeout(HANDSHAKE_TIMEOUT_MS);
        DataOutputStream out = new DataOutputStream(socket.getOutputStream());
        DataInputStream in = new DataInputStream(socket.getInputStream());

        byte[] request = MessageEnvelope.newBuilder()
                .setType(MessageType.AUTH_REQUEST)
                .setPayload(AuthRequest.newBuilder().setToken(token).build().toByteString())
                .build().toByteArray();
        out.writeInt(request.length);
        out.write(request);
        out.flush();

        int length = in.readInt();
        if (length < 0 || length > 1024 * 1024) {
            throw new IOException("Authentication failed: unexpected reply from the broker");
        }
        byte[] reply = new byte[length];
        in.readFully(reply);
        MessageEnvelope envelope = MessageEnvelope.parseFrom(reply);
        if (envelope.getType() != MessageType.AUTH_RESPONSE) {
            throw new IOException("Authentication failed: the broker does not support authentication or rejected the request");
        }
        AuthResponse response = AuthResponse.parseFrom(envelope.getPayload());
        if (!response.getSuccess()) {
            throw new AuthenticationFailedException(response.getErrorMessage());
        }
        socket.setSoTimeout(previousTimeout);
    }

    /** The broker refused the token. Retrying with the same token cannot succeed. */
    public static final class AuthenticationFailedException extends IOException {
        public AuthenticationFailedException(String message) {
            super("Authentication failed: " + (message == null || message.isEmpty() ? "invalid token" : message));
        }
    }
}
