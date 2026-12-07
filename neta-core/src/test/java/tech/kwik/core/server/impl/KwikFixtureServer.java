/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package tech.kwik.core.server.impl;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Predicate;
import tech.kwik.agent15.engine.TlsServerEngineFactory;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.Aead;
import tech.kwik.core.crypto.ConnectionSecrets;
import tech.kwik.core.crypto.CryptoStream;
import tech.kwik.core.crypto.MissingKeysException;
import tech.kwik.core.impl.*;
import tech.kwik.core.log.Logger;
import tech.kwik.core.packet.*;
import tech.kwik.core.server.*;

/** Loopback listener that routes datagrams to Kwik and allows a fixture to supply a TLS engine factory. */
public final class KwikFixtureServer implements ServerConnector, Context {
    private final    DatagramSocket               socket;
    private final    List<Version>                versions;
    private final    RetryTokenManager            retryTokens;
    private final    boolean                      largeHello;
    private final    Logger                       log;
    private final    TlsServerEngineFactory       tls;
    private final    ServerConnectionRegistryImpl routes;
    private final    ServerConnectionFactory      connections;
    private final    ApplicationProtocolRegistry  protocols = new ApplicationProtocolRegistry();
    private final    ExecutorService              executor  = Executors.newSingleThreadExecutor();
    private final    ScheduledExecutorService     timer     = Executors.newSingleThreadScheduledExecutor();
    private final    Thread                       receiver  = new Thread(this::receive, "Kwik fixture UDP receiver");
    private final    int                          cidLength;
    private volatile boolean                      closing;

    public KwikFixtureServer(DatagramSocket socket, Version version, TlsServerEngineFactory tls, Logger log) {
        this(socket, List.of(version), tls, defaultConfig(false), false, false, log);
    }

    public KwikFixtureServer(DatagramSocket socket, List<Version> versions, TlsServerEngineFactory tls, ServerConnectionConfig config, boolean singleCidlessConnection, boolean largeHello, Logger log) {
        this.socket = socket;
        this.versions = List.copyOf(versions);
        this.tls = tls;
        this.log = log;
        this.cidLength = singleCidlessConnection ? 0 : config.connectionIdLength();
        this.largeHello = largeHello;
        this.retryTokens = config.retryRequired() == ServerConnectionConfig.RetryRequired.Always ? new RetryTokenManager(this.cidLength, elapsedClock().withZone(ZoneOffset.UTC)) : null;
        this.routes = new ServerConnectionRegistryImpl(log);
        var handshakeTimeout = Duration.ofSeconds(10);
        ServerConnectionConfig connectionConfig = singleCidlessConnection ? new ZeroLengthConfig(config) : config;
        this.connections = new ServerConnectionFactory(socket, tls, config, List.of(), handshakeTimeout, this.protocols, this.routes, this::connectionClosed, log) {
            @Override
            public ServerConnectionImpl createNewConnection(Version version, InetSocketAddress address, byte[] scid, byte[] originalDcid, byte[] retryScid, CryptoStream crypto) {
                return new FilterableConnection(version, socket, address, scid, originalDcid, retryScid, crypto, tls, connectionConfig, protocols, routes, KwikFixtureServer.this::connectionClosed, handshakeTimeout, log);
            }
        };
    }

    public static void afterReceive(ServerConnectionImpl connection, Runnable action) {
        ((FilterableConnection) connection).afterReceive = action;
    }

    public static void filterReceived(ServerConnectionImpl connection, Predicate<QuicPacket> filter) {
        if (!(connection instanceof FilterableConnection peer)) {
            throw new IllegalArgumentException("Connection is not owned by the Kwik test listener");
        }
        peer.addFilter((packet, metadata) -> filter.test(packet));
    }

    public static ServerConnectionConfig defaultConfig(boolean retry) {
        return ServerConnectionConfig.builder().retryRequired(retry).maxBidirectionalStreamBufferSize(1_000_000).maxUnidirectionalStreamBufferSize(1_000_000).maxConnectionBufferSize(10_000_000).maxOpenPeerInitiatedBidirectionalStreams(100).maxOpenPeerInitiatedUnidirectionalStreams(10).build();
    }

    private static InstantSource elapsedClock() {
        Instant start = Instant.now();
        long startNanos = System.nanoTime();
        return () -> start.plusNanos(System.nanoTime() - startNanos);
    }

    private void connectionClosed(ServerConnectionImpl connection) {
        var route = this.routes.removeConnection(connection);
        if (route != null) {
            route.dispose();
        }
    }

    @Override
    public void registerApplicationProtocol(String protocol, ApplicationProtocolConnectionFactory factory) {
        this.protocols.registerApplicationProtocol(protocol, factory);
    }

    @Override
    public Set<String> getRegisteredApplicationProtocols() {
        return this.protocols.getRegisteredApplicationProtocols();
    }

    public void registerIssuedConnectionId(ServerConnectionImpl connection, byte[] cid) {
        var initial = this.routes.isExistingConnection(connection.getInitialRemoteAddress(), connection.getInitialConnectionId()).orElseThrow();
        this.routes.registerAdditionalConnectionId(connection.getInitialConnectionId(), cid);
        if (this.routes.isExistingConnection(connection.getInitialRemoteAddress(), cid).orElse(null) != initial) {
            throw new IllegalStateException("Kwik did not register the alternate CID on the same connection");
        }
    }

    @Override
    public void start() {
        this.receiver.start();
    }

    private void receive() {
        var input = new DatagramPacket(new byte[65535], 65535);
        try {
            while (!this.socket.isClosed()) {
                this.socket.receive(input);
                byte[] bytes = Arrays.copyOf(input.getData(), input.getLength());
                input.setLength(input.getData().length);
                var source = (InetSocketAddress) input.getSocketAddress();
                route(source, ByteBuffer.wrap(bytes));
            }
        } catch (IOException failure) {
            if (!this.closing) {
                this.log.error("Kwik fixture receive failed", failure);
            }
        }
    }

    private void route(InetSocketAddress source, ByteBuffer packet) {
        if (!packet.hasRemaining()) {
            return;
        }
        byte flags = packet.get();
        if (flags < 0) {
            routeLongHeader(source, packet, flags);
        } else if ((flags & 0xc0) == 0x40 && packet.remaining() > this.cidLength + 2) {
            byte[] cid = new byte[this.cidLength];
            packet.get(cid);
            this.routes.isExistingConnection(source, cid).ifPresent(route -> route.parsePackets(0, Instant.now(), packet.rewind(), source));
        }
    }

    private void routeLongHeader(InetSocketAddress source, ByteBuffer packet, byte flags) {
        if (packet.remaining() < 6) {
            return;
        }
        int wireVersion = packet.getInt();
        Version version = this.versions.stream().filter(item -> item.getId() == wireVersion).findFirst().orElse(null);
        int cidLength = Byte.toUnsignedInt(packet.get());
        if (cidLength >= packet.remaining() || (version != null && cidLength > 20)) {
            return;
        }
        byte[] cid = new byte[cidLength];
        packet.get(cid);
        int sourceLength = Byte.toUnsignedInt(packet.get());
        if (sourceLength >= packet.remaining() || (version != null && sourceLength > 20)) {
            return;
        }
        byte[] sourceCid = new byte[sourceLength];
        packet.get(sourceCid);
        if (version == null) {
            if (packet.limit() >= 1200) {
                this.log.received(Instant.now(), 0, null, cid, sourceCid);
                sendStateless(source, new VersionNegotiationPacket(this.versions, cid, sourceCid), null);
            }
            return;
        }

        var route = this.routes.isExistingConnection(source, cid).orElse(null);
        if (route == null) {
            if (this.closing || !InitialPacket.isInitial(flags, wireVersion)) {
                return;
            }
            if (this.largeHello && openLargeHello(source, version, cid, sourceCid, packet.duplicate().rewind())) {
                return;
            }
            var candidate = new ServerConnectionCandidate(this, version, source, sourceCid, cid, this.connections, this.routes, this.retryTokens, this::sendStateless, this.log);
            this.routes.registerConnection(new InitialPacketFilterProxy(candidate, version, this.log), cid);
            route = candidate;
        }
        route.parsePackets(0, Instant.now(), packet.rewind(), source);
    }

    // Kwik's standard candidate buffers the entire ClientHello with a 3000-byte cap.
    // For this loopback fragmentation test, admit the authenticated Initial and let
    // the server connection reassemble the actual TLS bytes across subsequent packets.
    private boolean openLargeHello(InetSocketAddress source, Version version, byte[] dcid, byte[] scid, ByteBuffer data) {
        int size = data.remaining();
        if (size < 1200 || dcid.length < 8) {
            return true;
        }
        var first = new InitialPacket(version);
        var keys = new ConnectionSecrets(VersionHolder.with(version), Role.Server, null, log);
        keys.computeInitialKeys(dcid);
        try {
            first.parse(data, keys.getPeerAead(EncryptionLevel.Initial), 0, log, 0);
        } catch (InvalidPacketException | DecryptionException | MissingKeysException | TransportError invalid) {
            log.debug("Dropped unreadable fixture Initial: " + invalid.getMessage());
            return true;
        }
        byte[] original = dcid;
        if (retryTokens != null) {
            byte[] token = first.getToken();
            if (token == null || token.length == 0) {
                return false; // The standard candidate issues Retry.
            }
            var validated = retryTokens.validateToken(token, source, dcid);
            if (validated.isEmpty()) {
                return false; // The standard candidate sends INVALID_TOKEN.
            }
            original = validated.get();
        }
        var peer = connections.createNewConnection(version, source, scid, original, retryTokens == null ? null : dcid, null);
        var metadata = new PacketMetaData(Instant.now(), source, 0, size);
        var route = connections.createServerConnectionProxy(peer, List.of(first), data, metadata);
        routes.registerConnection(route, dcid);
        routes.registerConnection(route, peer.getInitialConnectionId());
        peer.increaseAntiAmplificationLimit(size);
        log.received(metadata.timeReceived(), 0, first);
        return true;
    }

    private void sendStateless(InetSocketAddress target, QuicPacket packet, Aead aead) {
        byte[] bytes = packet.generatePacketBytes(aead);
        try {
            this.socket.send(new DatagramPacket(bytes, bytes.length, target));
            this.log.sent(Instant.now(), packet);
        } catch (IOException failure) {
            this.log.error("Kwik fixture send failed", failure);
        }
    }

    @Override
    public ExecutorService getSharedServerExecutor() {
        return this.executor;
    }

    @Override
    public ScheduledExecutorService getSharedScheduledExecutor() {
        return this.timer;
    }

    @Override
    public void close() {
        this.closing = true;
        try {
            this.routes.getAllConnections().forEach(ServerConnectionProxy::closeConnection);
            this.routes.waitForAllConnectionsToClose(Duration.ofSeconds(2));
        } finally {
            this.socket.close();
            try {
                this.receiver.join(2000);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
            } finally {
                this.routes.getAllConnections().forEach(ServerConnectionProxy::dispose);
                this.executor.shutdownNow();
                this.timer.shutdownNow();
                this.tls.dispose();
            }
        }
    }

    private static final class FilterableConnection extends ServerConnectionImpl {
        private volatile Runnable                                afterReceive;
        private volatile BiPredicate<QuicPacket, PacketMetaData> discard;

        private FilterableConnection(Version version, DatagramSocket socket, InetSocketAddress address, byte[] scid, byte[] originalDcid, byte[] retryScid, CryptoStream crypto, TlsServerEngineFactory tls, ServerConnectionConfig config, ApplicationProtocolRegistry protocols, ServerConnectionRegistryImpl routes, Consumer<ServerConnectionImpl> onClose, Duration handshakeTimeout, Logger log) {
            super(version, socket, address, scid, originalDcid, retryScid, crypto, tls, config, List.of(), protocols, routes, onClose, handshakeTimeout, log);
        }

        private synchronized void addFilter(BiPredicate<QuicPacket, PacketMetaData> filter) {
            var previous = this.discard;
            this.discard = previous == null ? filter : filter.or(previous);
        }

        @Override
        protected PacketFilter createProcessorChain() {
            PacketFilter original = super.createProcessorChain();
            return (packet, metadata) -> {
                var filter = this.discard;
                // This hook runs after authentication and only matches valid CIDs, before duplicate and ACK processing.
                if (filter == null || !checkDestinationConnectionId(packet) || !filter.test(packet, metadata)) {
                    try {
                        original.processPacket(packet, metadata);
                    } finally {
                        var action = afterReceive;
                        if (action != null)
                            action.run();
                    }
                }
            };
        }
    }

    private record ZeroLengthConfig(ServerConnectionConfig delegate) implements ServerConnectionConfig {

        @Override
            public int connectionIdLength() {
                return 0;
            }

            @Override
            public ServerConnectionConfig merge(ApplicationProtocolSettings protocol) {
                return new ZeroLengthConfig(this.delegate.merge(protocol));
            }

            @Override
            public int maxIdleTimeout() {
                return this.delegate.maxIdleTimeout();
            }

            @Override
            public int maxOpenPeerInitiatedUnidirectionalStreams() {
                return this.delegate.maxOpenPeerInitiatedUnidirectionalStreams();
            }

            @Override
            public long maxTotalPeerInitiatedUnidirectionalStreams() {
                return this.delegate.maxTotalPeerInitiatedUnidirectionalStreams();
            }

            @Override
            public int maxOpenPeerInitiatedBidirectionalStreams() {
                return this.delegate.maxOpenPeerInitiatedBidirectionalStreams();
            }

            @Override
            public long maxTotalPeerInitiatedBidirectionalStreams() {
                return this.delegate.maxTotalPeerInitiatedBidirectionalStreams();
            }

            @Override
            public long maxConnectionBufferSize() {
                return this.delegate.maxConnectionBufferSize();
            }

            @Override
            public long maxUnidirectionalStreamBufferSize() {
                return this.delegate.maxUnidirectionalStreamBufferSize();
            }

            @Override
            public long maxBidirectionalStreamBufferSize() {
                return this.delegate.maxBidirectionalStreamBufferSize();
            }

            @Override
            public boolean useStrictSmallestAllowedMaximumDatagramSize() {
                return this.delegate.useStrictSmallestAllowedMaximumDatagramSize();
            }

            @Override
            public RetryRequired retryRequired() {
                return this.delegate.retryRequired();
            }

            @Override
            public int initialRtt() {
                return this.delegate.initialRtt();
            }
        }
}
