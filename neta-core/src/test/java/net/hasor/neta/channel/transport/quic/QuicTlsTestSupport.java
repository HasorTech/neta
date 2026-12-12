/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.Optional;
import java.util.function.LongSupplier;
import javax.net.ssl.TrustManagerFactory;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicAckFrames;
import net.hasor.neta.channel.transport.quic.parameter.QuicLocalTransportParameters;
import net.hasor.neta.channel.transport.quic.tls.QuicTicketTestSupport;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsCredentials;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import static org.junit.jupiter.api.Assertions.fail;

public final class QuicTlsTestSupport {
    public static QuicLocalTransportParameters localParameters(QuicSoConfig config) {
        QuicSoConfig settings = config == null ? new QuicSoConfig() : config;
        return new QuicLocalTransportParameters(settings, new QuicProvider.EndpointSettings(settings).maxUdpPayloadSize);
    }

    public static void configureTicketPolicy(QuicTlsEngine tls, QuicTicketPolicy policy, java.net.SocketAddress remote) {
        QuicTlsTicketPolicy.configure(tls, policy, remote);
    }

    public static void offerEarlyData(QuicTlsEngine tls, QuicEarlyData earlyData) {
        tls.offerEarlyData(earlyData::permittedBy);
    }

    /**
     * Creates a TLS 1.3/QUIC engine for the given role, where clientMode=true means client and
     * false means server.
     */
    public static QuicTlsEngine engine(SslCertConfig certConfig, QuicSoConfig soConfig, SoChannel<?> channel, boolean clientMode) throws GeneralSecurityException {
        String peerHost = null;
        if (clientMode && channel == null) {
            // Engine-only handshakes have no socket address. Use the identity of the fixture certificate.
            peerHost = "localhost";
        } else if (clientMode && channel.getRemoteAddr() instanceof InetSocketAddress address) {
            peerHost = address.getHostString();
        }
        return engine(certConfig, soConfig, channel, clientMode, peerHost);
    }

    public static QuicTlsEngine engine(SslCertConfig certConfig, QuicSoConfig soConfig, SoChannel<?> channel, boolean clientMode, String peerHost) throws GeneralSecurityException {
        return engine(certConfig, soConfig, channel, clientMode, peerHost, soConfig != null ? soConfig.getQuicVersion() : QuicVersion.V1);
    }

    public static QuicTlsEngine engine(SslCertConfig certConfig, QuicSoConfig soConfig, SoChannel<?> channel, boolean clientMode, String peerHost, QuicVersion version) throws GeneralSecurityException {
        return engine(certConfig, soConfig, channel, clientMode, peerHost, version, 0);
    }

    public static QuicTlsEngine engine(SslCertConfig certConfig, QuicSoConfig soConfig, SoChannel<?> channel, boolean clientMode, String peerHost, QuicVersion version, int originalVersion) throws GeneralSecurityException {
        return engine(certConfig, soConfig, channel, clientMode, peerHost, version, originalVersion, null);
    }

    public static QuicTlsEngine engine(SslCertConfig certConfig, QuicSoConfig soConfig, SoChannel<?> channel, boolean clientMode, String peerHost, QuicVersion version, int originalVersion, QuicTlsCredentials credentials) throws GeneralSecurityException {
        var engine = new QuicTlsEngine(certConfig, QuicTlsTestSupport.localParameters(soConfig), channel, clientMode, peerHost, version, originalVersion, credentials);
        QuicTlsTicketPolicy.configure(engine, soConfig == null ? null : soConfig.getTicketPolicy(), null);
        return engine;
    }

    /**
     * Creates a TLS 1.3/QUIC engine in server mode for compatibility with older call sites.
     */
    public static QuicTlsEngine engine(SslCertConfig certConfig, QuicSoConfig soConfig, SoChannel<?> channel) throws GeneralSecurityException {
        return engine(certConfig, soConfig, channel, false);
    }

    private QuicTlsTestSupport() {
    }

    public static void traceHandshake(QuicSoConfig settings, java.util.function.BiConsumer<java.net.SocketAddress, String> trace) {
        settings.handshakeTrace = trace;
    }

    public static byte[] encodeEmptyEarlyDatagram(QuicVersion version, byte[] psk, byte[] clientHello, byte[] destination, byte[] source, long packetNumber, int padding) throws Exception {
        byte[] early = QuicCrypto.hkdfExtract(new byte[32], psk);
        byte[] traffic = QuicCrypto.deriveSecret(early, "c e traffic", QuicCrypto.sha256(clientHello));
        byte[][] keys = QuicCrypto.derivePacketKeys(traffic, version);
        byte[] payload = new byte[padding + 1];
        payload[padding] = 0x30;
        return QuicPacket.buildLongHeaderPacket(version, QuicPacket.TYPE_0RTT, destination, source, null, packetNumber, payload, keys[0], keys[1], keys[2], 0);
    }

    public static QuicTicketPolicy withEarlyDataState(java.util.function.Supplier<byte[]> state) {
        return new QuicTicketPolicy() {
            @Override
            public QuicTicketDecision decideTicket(QuicTicketContext context) {
                return QuicTicketDecision.allow(state.get());
            }

            @Override
            public boolean acceptRemoteTicket(QuicTicketContext context, Optional<byte[]> savedSnapshot) {
                return savedSnapshot.filter(saved -> java.util.Arrays.equals(state.get(), saved)).isPresent();
            }
        };
    }

    /** Recovery probes also carry PING frames, but have no application RTT waiter. */
    public static long minimumRtt(QuicChannel channel) {
        return channel.asyncChannel().getSentPacketTracker().getMinRtt();
    }

    public static boolean hasPendingPing(QuicChannel channel, long number) {
        return channel.asyncChannel().hasPendingPing(number);
    }

    /** Wait for the asynchronous DATAGRAM writer to enter the connection's priority scheduler. */
    public static void awaitDatagramPriority(QuicChannel channel, int priority) throws InterruptedException {
        var transport = channel.asyncChannel();
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() - deadline < 0) {
            if (transport.hasDatagramPriority(priority)) {
                return;
            }
            Thread.sleep(1);
        }
        fail("DATAGRAM priority " + priority + " did not become ready while feedback was held");
    }

    public static void useServerTicketClock(QuicSoConfig config, LongSupplier clock) {
        config.ticketClock = clock;
    }

    public static int serverTicketCount(NetListen listener) {
        return ((QuicListen) listener).cachedTicketCount();
    }

    public static boolean hasClientTicket(QuicSoConfig config, int peerPort) {
        return clientTicketCount(config, peerPort) > 0;
    }

    public static int clientTicketCount(QuicSoConfig config, int peerPort) {
        return QuicTicketTestSupport.clientTicketCount(config, peerPort);
    }

    public static void assertTicketDatagramLimit(QuicSoConfig config, int port, long limit) {
        QuicTicketTestSupport.assertTicketDatagramLimit(config, port, limit);
    }

    public static void verifyClientEarlyDataTicket(QuicSoConfig config, int port, boolean enabled) {
        QuicTicketTestSupport.verifyClientEarlyDataTicket(config, port, enabled);
    }

    public static void addClientTicketWithoutPeerIdentity(QuicSoConfig config, int port) {
        QuicTicketTestSupport.addClientTicketWithoutPeerIdentity(config, port);
    }

    public static long committedEct0Packets(QuicChannel channel) {
        var sentPackets = channel.asyncChannel().getSentPacketTracker();
        synchronized (sentPackets) {
            return sentPackets.applicationEcn.sentCount();
        }
    }

    public static long peerAckDelayMicros(QuicChannel channel, byte[] ackPayload) {
        return channel.asyncChannel().getHandshake().peerAckDelayMicros(QuicAckFrames.decode(ackPayload, 0, false));
    }

    public static boolean handshakeKeysMatchConfirmation(QuicChannel channel, boolean confirmed) {
        QuicAsyncChannelHandshake handshake = channel.asyncChannel().getHandshake();
        synchronized (handshake) {
            QuicTlsEngine tls = handshake.getTlsEngine();
            return handshake.isEstablished() == confirmed && handshake.hasHandshakeKeys() != confirmed && (tls.getClientHandshakeKeys() == null) == confirmed && (tls.getServerHandshakeKeys() == null) == confirmed;
        }
    }

    public static SslCertConfig clientConfig() throws Exception {
        SslCertConfig config = new SslCertConfig();
        config.setAppProtocol(new String[] { "neta-quic-test" });
        config.setSniHostName("localhost");
        KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        trust.setCertificateEntry("quic-localhost", certificate()[0]);
        TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(trust);
        config.setTrustManagers(factory.getTrustManagers());
        return config;
    }

    public static SslCertConfig serverConfig() throws Exception {
        SslCertConfig config = new SslCertConfig();
        config.setAppProtocol(new String[] { "neta-quic-test" });
        config.setCertChainDirect(certificate());
        try (InputStream input = QuicTlsTestSupport.class.getResourceAsStream("/ssl/ca/server.pem")) {
            config.setPrivateKeyDirect(SslUtils.toPrivateKey(input, null));
        }
        return config;
    }

    public static X509Certificate[] certificate() throws Exception {
        try (InputStream input = QuicTlsTestSupport.class.getResourceAsStream("/ssl/ca/server.crt")) {
            return SslUtils.toX509Certificates(input);
        }
    }
}
