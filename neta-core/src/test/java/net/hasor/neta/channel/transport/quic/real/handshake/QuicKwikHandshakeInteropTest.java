/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.TrustManagerFactory;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.*;
import net.hasor.neta.channel.transport.quic.real.crypto.KwikHandshakeFragments;
import net.hasor.neta.channel.transport.quic.real.stream.KwikStreamMessages;
import net.hasor.neta.channel.transport.quic.real.wire.OriginalVersionProbeSocket;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.string.StringDuplex;
import org.bouncycastle.asn1.ASN1ObjectIdentifier;
import org.bouncycastle.asn1.DEROctetString;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.kwik.agent15.TlsConstants.CipherSuite;
import tech.kwik.agent15.TlsConstants.SignatureScheme;
import tech.kwik.agent15.extension.*;
import tech.kwik.agent15.handshake.ClientHello;
import tech.kwik.agent15.handshake.ServerHello;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicStream;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.crypto.ConnectionSecrets;
import tech.kwik.core.frame.*;
import tech.kwik.core.generic.IntegerTooLargeException;
import tech.kwik.core.generic.InvalidIntegerEncodingException;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.*;
import tech.kwik.core.log.Logger;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.*;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import tech.kwik.core.server.impl.KwikFixtureServer;
import static net.hasor.neta.channel.transport.quic.real.KwikEndpoints.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikHandshakeInteropTest {
    private static final byte[] REQUEST  = "request".getBytes(StandardCharsets.UTF_8);
    private static final byte[] RESPONSE = "response".getBytes(StandardCharsets.UTF_8);

    private static X509Certificate largeCertificate;

    @BeforeAll
    static void prepareLargeCertificate() throws Exception {
        var tls = QuicTlsTestSupport.serverConfig();
        var certificate = KwikPeer.selfSignedServerTemplate(tls.getCertChainDirect()[0]);
        certificate.addExtension(new ASN1ObjectIdentifier("2.25.18001"), false, new DEROctetString(new byte[30_000]));
        var signer = new JcaContentSignerBuilder("SHA256withRSA").build(tls.getPrivateKeyDirect());
        largeCertificate = new JcaX509CertificateConverter().getCertificate(certificate.build(signer));
        assertTrue(largeCertificate.getEncoded().length > 29_440, "certificate must exceed twice the initial congestion window");
    }

    @ParameterizedTest
    @CsvSource({ "V1,1", "V1,2", "V2,1", "V2,2" })
    void handshakeDoneRecoversAfterLoss(QuicConnection.QuicVersion version, int drops) throws Exception {
        var settings = config(version, true).setConnectionIdLength(20);
        var gate = new KwikApplicationReceiveGate(version, Role.Server);
        var trace = new HandshakeDoneLoss(drops, gate);
        try (var socket = new KwikFeedbackSocket(gate)) {
            exchangeWithNetaServer(version, socket, settings, QuicTlsTestSupport.certificate()[0], trace);
            assertTrue(trace.keysDiscarded.get(2, TimeUnit.SECONDS));
        }
    }

    private static final class HandshakeDoneLoss extends KwikApplicationPacketTrace {
        private final KwikApplicationReceiveGate gate;
        private final CompletableFuture<Boolean> keysDiscarded = new CompletableFuture<>();
        private final int                        drops;
        private final List<Long>                 numbers       = new ArrayList<>();
        private final List<Integer>              sizes         = new ArrayList<>();
        private final CompletableFuture<Void>    delivered     = new CompletableFuture<>();
        private       QuicClientConnection       peer;

        HandshakeDoneLoss(int drops, KwikApplicationReceiveGate gate) {
            super(gate);
            this.drops = drops;
            this.gate = gate;
        }

        void install(QuicClientConnection peer) {
            this.peer = peer;
            gate.arm((QuicConnectionImpl) peer, this::discard);
        }

        private synchronized boolean discard(QuicPacket packet, int datagramSize) {
            if (packet.getFrames().stream().noneMatch(HandshakeDoneFrame.class::isInstance)) {
                return false;
            }
            numbers.add(packet.getPacketNumber());
            sizes.add(datagramSize);
            if (numbers.size() <= drops) {
                return true;
            }
            delivered.complete(null);
            return false;
        }

        void verify() throws Exception {
            assertTrue(KwikConnectionTestAccess.isHandshakeConfirmed((QuicConnectionImpl) peer));
            synchronized (this) {
                assertTrue(numbers.size() > drops);
                for (int i = 0; i < numbers.size(); i++) {
                    assertTrue(sizes.get(i) >= 42, sizes::toString);
                    assertTrue(i == 0 || numbers.get(i) > numbers.get(i - 1), numbers::toString);
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void serverAcknowledgesMatchingName(QuicConnection.QuicVersion version) throws Exception {
        var settings = config(version, true);
        settings.getSslConfig().setSniHostName("LOCALHOST.");
        var extensionBlock = new CompletableFuture<ByteBuffer>();
        var trace = new NullLogger() {
            @Override
            public void received(Instant time, int datagram, QuicPacket packet) {
                for (var frame : packet.getFrames()) {
                    if (packet instanceof HandshakePacket && frame instanceof CryptoFrame data && data.getOffset() == 0) {
                        extensionBlock.complete(ByteBuffer.wrap(data.getStreamData()));
                    }
                }
            }
        };
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            exchangeWithNetaServer(version, socket, settings, QuicTlsTestSupport.certificate()[0], trace);
            var tls = extensionBlock.get(2, TimeUnit.SECONDS);
            assertEquals(8, tls.get(), "expected TLS EncryptedExtensions");
            tls.position(4);
            int size = Short.toUnsignedInt(tls.getShort());
            var extensions = tls.slice(6, size);
            int names = 0;
            while (extensions.hasRemaining()) {
                int type = Short.toUnsignedInt(extensions.getShort());
                int length = Short.toUnsignedInt(extensions.getShort());
                if (type == 0) {
                    assertEquals(0, length);
                    names++;
                }
                extensions.position(extensions.position() + length);
            }
            assertEquals(1, names);
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,name,368", "V2,name,368", "V1,alpn,376", "V2,alpn,376", "V1,selector,376", "V2,selector,376", "V1,missing,376", "V2,missing,376", "V1,cipher,296", "V2,cipher,296", "V1,signature,296", "V2,signature,296" })
    void serverRejectsIncompatibleClientHello(QuicConnection.QuicVersion version, String mode, long expected) throws Exception {
        var settings = config(version, true);
        switch (mode) {
            case "name" -> settings.getSslConfig().setSniHostName("other.example");
            case "alpn" -> settings.getSslConfig().setAppProtocol(new String[] { "server-only" });
            case "selector" -> settings.getSslConfig().setAppProtocolSelector((channel, protocols) -> null);
            case "missing", "cipher", "signature" -> {
            }
            default -> throw new IllegalArgumentException(mode);
        }
        var closeCode = new CompletableFuture<Long>();
        var sentHello = new CompletableFuture<byte[]>();
        var trace = new NullLogger() {
            @Override
            public void sent(Instant time, List<QuicPacket> packets) {
                for (var packet : packets) {
                    if (packet instanceof InitialPacket) {
                        for (var frame : packet.getFrames()) {
                            if (frame instanceof CryptoFrame crypto && crypto.getOffset() == 0) {
                                sentHello.complete(crypto.getStreamData());
                            }
                        }
                    }
                }
            }

            @Override
            public void received(Instant time, int datagram, QuicPacket packet) {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof ConnectionCloseFrame close && close.hasTransportError()) {
                        closeCode.complete(close.getErrorCode());
                    }
                }
            }
        };
        var manager = new NetManager();
        try {
            var initialized = new AtomicBoolean();
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> initialized.set(true), settings);
            var builder = client(listener.getListenPort(), version).logger(trace);
            if ("cipher".equals(mode)) {
                builder.cipherSuite(CipherSuite.TLS_AES_256_GCM_SHA384);
            }
            var peer = builder.build();
            try {
                if ("missing".equals(mode)) {
                    KwikTransportPeer.omitClientAlpn(peer);
                } else if ("signature".equals(mode)) {
                    KwikTransportPeer.offerOnlyEcdsaSignature(peer);
                }
                assertThrows(IOException.class, peer::connect);
                var hello = ClientHello.parse(ByteBuffer.wrap(sentHello.get(3, TimeUnit.SECONDS)), null);
                assertEquals(!"missing".equals(mode), hello.getExtensions().stream().anyMatch(ApplicationLayerProtocolNegotiationExtension.class::isInstance));
                if ("cipher".equals(mode)) {
                    assertEquals(List.of(CipherSuite.TLS_AES_256_GCM_SHA384), hello.getCipherSuites());
                } else if ("signature".equals(mode)) {
                    var signatures = hello.getExtensions().stream().filter(SignatureAlgorithmsExtension.class::isInstance).map(SignatureAlgorithmsExtension.class::cast).findFirst().orElseThrow();
                    assertEquals(List.of(SignatureScheme.ecdsa_secp256r1_sha256), signatures.getSignatureAlgorithms());
                }
                assertEquals(expected, closeCode.get(3, TimeUnit.SECONDS));
                assertFalse(initialized.get());
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void clientReceivesPeerAlpnRejectionWithoutTimeout(QuicConnection.QuicVersion version) throws Exception {
        var settings = config(version, false);
        settings.getSslConfig().setAppProtocol(new String[] { "client-only" });
        var sentCode = new CompletableFuture<Long>();
        var trace = new NullLogger() {
            @Override
            public void sent(Instant time, QuicPacket packet) {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof ConnectionCloseFrame close && close.hasTransportError()) {
                        sentCode.complete(close.getErrorCode());
                    }
                }
            }

            @Override
            public void sent(Instant time, List<QuicPacket> packets) {
                packets.forEach(packet -> sent(time, packet));
            }
        };
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            var peer = server(socket, version, trace);
            try {
                peer.registerApplicationProtocol(ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
                });
                peer.start();
                var initialized = new AtomicBoolean();
                var attempt = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), settings);
                var failure = assertThrows(ExecutionException.class, () -> attempt.get(4, TimeUnit.SECONDS));
                var close = assertInstanceOf(QuicException.class, failure.getCause());
                assertEquals(0x178L, sentCode.get(2, TimeUnit.SECONDS));
                assertEquals(0x178L, close.getErrorCode());
                assertFalse(initialized.get());
            } finally {
                closeTestServer(peer);
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,false", "V2,true,false", "V1,false,false", "V2,false,false", "V1,true,true", "V2,true,true" })
    void helloUsesNullCompressionAndOfferedCipherSuite(QuicConnection.QuicVersion version, boolean netaServer, boolean grease) throws Exception {
        var clientWire = new CompletableFuture<byte[]>();
        var serverWire = new CompletableFuture<byte[]>();
        var trace = new NullLogger() {
            @Override
            public void sent(Instant time, List<QuicPacket> packets) {
                packets.forEach(this::observe);
            }

            @Override
            public void received(Instant time, int datagram, QuicPacket packet) {
                observe(packet);
            }

            private void observe(QuicPacket packet) {
                if (packet instanceof InitialPacket) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof CryptoFrame crypto && crypto.getOffset() == 0 && crypto.getLength() >= 4) {
                            byte[] bytes = crypto.getStreamData();
                            if (bytes[0] == 1) {
                                clientWire.complete(bytes);
                            } else if (bytes[0] == 2) {
                                serverWire.complete(bytes);
                            }
                        }
                    }
                }
            }
        };
        var settings = config(version, netaServer);
        var certificate = QuicTlsTestSupport.certificate()[0];
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            if (netaServer) {
                exchangeWithNetaServer(version, socket, settings, certificate, trace, grease);
            } else {
                exchangeWithTracedServer(version, socket, settings, certificate, trace);
            }
        }
        // Agent15 rejects any non-null legacy compression during both decodes.
        byte[] helloBytes = clientWire.get(2, TimeUnit.SECONDS);
        var client = ClientHello.parse(ByteBuffer.wrap(helloBytes), null);
        if (grease) {
            // Agent15 normalizes supported_versions when it parses the ClientHello.
            assertTrue(java.util.HexFormat.of().formatHex(helloBytes).contains("002b0005047a7a0304"));
            assertTrue(client.getExtensions().stream().anyMatch(e -> e.getType() == 0x7a7a));
        }
        var wire = ByteBuffer.wrap(serverWire.get(2, TimeUnit.SECONDS));
        var server = assertInstanceOf(ServerHello.class, ServerHello.parse(wire, wire.remaining()));
        assertEquals(CipherSuite.TLS_AES_128_GCM_SHA256, server.getCipherSuite());
        assertTrue(client.getCipherSuites().contains(server.getCipherSuite()));
        assertTrue(client.getExtensions().stream().filter(SignatureAlgorithmsExtension.class::isInstance).map(SignatureAlgorithmsExtension.class::cast).anyMatch(extension -> !extension.getSignatureAlgorithms().isEmpty()));
        assertTrue(server.getExtensions().stream().filter(SupportedVersionsExtension.class::isInstance).map(SupportedVersionsExtension.class::cast).anyMatch(SupportedVersionsExtension::containsTls13));
        var offered = client.getExtensions().stream().filter(KeyShareExtension.class::isInstance).map(KeyShareExtension.class::cast).findFirst().orElseThrow().getKeyShareEntries();
        var groups = client.getExtensions().stream().filter(SupportedGroupsExtension.class::isInstance).map(SupportedGroupsExtension.class::cast).findFirst().orElseThrow().getNamedGroups();
        int previous = -1;
        for (var entry : offered) {
            int position = groups.indexOf(entry.getNamedGroup());
            assertTrue(position > previous, "Key shares must follow supported group order without duplicates");
            previous = position;
        }
        var selected = server.getExtensions().stream().filter(KeyShareExtension.class::isInstance).map(KeyShareExtension.class::cast).findFirst().orElseThrow().getKeyShareEntries();
        assertEquals(1, selected.size());
        var share = selected.get(0);
        assertTrue(offered.stream().anyMatch(entry -> entry.getNamedGroup() == share.getNamedGroup()));
        switch (share.getNamedGroup()) {
            case x25519 -> assertEquals(32, share.getKeyExchangeData().length);
            case secp256r1 -> assertEquals(65, share.getKeyExchangeData().length);
            default -> fail("Unexpected TLS group: " + share.getNamedGroup());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void defaultNetaListenerAcceptsV2AlongsideV1(boolean concurrentV1) throws Exception {
        var settings = new QuicSoConfig().setTicketPolicy(QuicTicketPolicy.ACCEPT).setStreamMode(QuicChannelMode.STREAM);
        settings.setSslConfig(QuicTlsTestSupport.serverConfig());
        var manager = new NetManager();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                    ctx.addLast(new QuicMessageByteBufDuplex());
                    ctx.addLastDecoder(new LineBasedFrameHandler());
                    ctx.addLast(new StringDuplex());
                    stream.subscribe(event -> stream.sendData(event.getData() + "\n"));
                }
            }, settings);
            int port = listener.getListenPort();
            var v2 = client(port, QuicConnection.QuicVersion.V2).build();
            try {
                KwikTransportPeer.configureClientTransportParameters(v2, QuicConnection.QuicVersion.V2, parameters -> parameters.setVersionInformation(new TransportParameters.VersionInformation(Version.QUIC_version_2, List.of(Version.QUIC_version_2))));
                if (concurrentV1) {
                    var v1 = client(port, QuicConnection.QuicVersion.V1).build();
                    try {
                        var connectV2 = CompletableFuture.runAsync(() -> {
                            try {
                                v2.connect();
                            } catch (IOException e) {
                                throw new CompletionException(e);
                            }
                        });
                        v1.connect();
                        connectV2.get(6, TimeUnit.SECONDS);
                        assertEchoOnVersion(v1, QuicConnection.QuicVersion.V1, "shared-v1\n");
                        assertEchoOnVersion(v2, QuicConnection.QuicVersion.V2, "shared-v2\n");
                    } finally {
                        v1.close();
                    }
                } else {
                    v2.connect();
                }
                assertEchoOnVersion(v2, QuicConnection.QuicVersion.V2, "v2-only\n");
                assertEquals(QuicVersion.V1, settings.getQuicVersion());
            } finally {
                v2.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void assertEchoOnVersion(QuicClientConnection peer, QuicConnection.QuicVersion version, String text) throws IOException {
        assertEquals(version, peer.getQuicVersion());
        var stream = peer.createStream(true);
        var payload = text.getBytes(StandardCharsets.US_ASCII);
        stream.getOutputStream().write(payload);
        stream.getOutputStream().close();
        assertArrayEquals(payload, stream.getInputStream().readNBytes(payload.length));
    }

    @ParameterizedTest
    @CsvSource({ "V1,V2,0", "V2,V1,127" })
    void netaClientNegotiatesVersionWithEitherUnusedBitPattern(QuicConnection.QuicVersion offered, QuicConnection.QuicVersion supported, int unused) throws Exception {
        try (var socket = new VersionNegotiationSocket(unused); var server = KwikTransportPeer.openSingleVersion(socket, supported)) {
            exchangeWithNetaClient(supported, socket, config(offered, false), QuicTlsTestSupport.certificate()[0], server);
            assertEquals(wireVersion(offered).getId(), socket.firstVersion.get(2, TimeUnit.SECONDS));
            assertEquals(wireVersion(supported).getId(), socket.restartedVersion.get(2, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void negotiatesFromOpaqueReservedVersion(QuicConnection.QuicVersion selected) throws Exception {
        var settings = config(selected, true).setStreamMode(QuicChannelMode.STREAM);
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                    ctx.addLast(new QuicMessageByteBufDuplex());
                    ctx.addLastDecoder(new LineBasedFrameHandler());
                    ctx.addLast(new StringDuplex());
                    stream.subscribe(event -> stream.sendData(event.getData() + "\n"));
                }
            }, settings);
            int port = listener.getListenPort();
            socket.connect(new InetSocketAddress("127.0.0.1", port));
            verifyStatelessNegotiation(socket);

            var peer = client(port, selected).socketFactory(destination -> socket).build();
            try {
                peer.connect();
                assertEchoOnVersion(peer, selected, "reserved-version-fallback\n");
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void verifyStatelessNegotiation(DatagramSocket socket) throws Exception {
        var random = new SecureRandom();
        byte[] destination = new byte[8];
        byte[] source = new byte[8];
        random.nextBytes(destination);
        random.nextBytes(source);
        var advertised = new ArrayList<Version>();
        advertised.add(Version.QUIC_version_1);
        advertised.add(Version.QUIC_version_2);
        for (int index = 1; index <= 293; index++) {
            advertised.add(Version.parse(0xff000000 + index));
        }
        byte[] versionZero = new VersionNegotiationPacket(advertised, source, destination).generatePacketBytes(null);
        assertTrue(versionZero.length >= 1200);
        byte[] unknownVersion = versionZero.clone();
        ByteBuffer.wrap(unknownVersion).putInt(1, 0x1a2a3a4a);
        byte[] opaqueVersion = Arrays.copyOf(unknownVersion, 1200);
        int bodyOffset = 7 + source.length + destination.length;
        Arrays.fill(opaqueVersion, bodyOffset, opaqueVersion.length, (byte) 'Q');

        socket.setSoTimeout(250);
        socket.send(new DatagramPacket(opaqueVersion, 1199));
        assertThrows(SocketTimeoutException.class, () -> socket.receive(new DatagramPacket(new byte[2048], 2048)));

        socket.setSoTimeout(2000);
        for (byte[] request : List.of(unknownVersion, opaqueVersion)) {
            socket.send(new DatagramPacket(request, request.length));
            var response = new DatagramPacket(new byte[2048], 2048);
            socket.receive(response);
            var bytes = ByteBuffer.wrap(response.getData(), response.getOffset(), response.getLength());
            assertEquals(0xc0, bytes.get(response.getOffset()) & 0xc0);
            assertEquals(0, bytes.getInt(response.getOffset() + 1));
            var packet = new VersionNegotiationPacket();
            packet.parse(bytes, null, 0, new NullLogger(), 0);
            assertArrayEquals(destination, packet.getSourceConnectionId());
            assertArrayEquals(source, packet.getDestinationConnectionId());
            assertEquals(Set.of(Version.QUIC_version_1, Version.QUIC_version_2), Set.copyOf(packet.getServerSupportedVersions()));
            assertFalse(bytes.hasRemaining());
        }

        socket.setSoTimeout(250);
        socket.send(new DatagramPacket(versionZero, versionZero.length));
        assertThrows(SocketTimeoutException.class, () -> socket.receive(new DatagramPacket(new byte[2048], 2048)));
        socket.setSoTimeout(0);
    }

    @Test
    void netaClientAcceptsMissingVersionInformationAfterNegotiatingV1() throws Exception {
        var v1 = QuicConnection.QuicVersion.V1;
        var v2 = QuicConnection.QuicVersion.V2;
        var trace = new TransportParameterTrace(v1, Role.Server, true);
        try (var socket = new VersionNegotiationSocket(0); var server = KwikTransportPeer.open(socket, v1, parameters -> parameters.setVersionInformation(null), trace)) {
            exchangeWithNetaClient(v1, socket, config(v2, false), QuicTlsTestSupport.certificate()[0], server);
            assertEquals(wireVersion(v2).getId(), socket.firstVersion.get(2, TimeUnit.SECONDS));
            assertEquals(wireVersion(v1).getId(), socket.restartedVersion.get(2, TimeUnit.SECONDS));
            assertNull(trace.awaitParameters(2).getVersionInformation());
        }
    }

    @Test
    void netaV1ServerAcceptsClientWithoutVersionInformation() throws Exception {
        var version = QuicConnection.QuicVersion.V1;
        var trace = new TransportParameterTrace(version, Role.Client, true);
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            exchangeWithNetaServer(version, socket, config(version, true), QuicTlsTestSupport.certificate()[0], trace);
            assertNull(trace.awaitParameters(2).getVersionInformation());
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void clientRejectsNegotiationContradictedByAuthenticatedVersions(QuicConnection.QuicVersion initial) throws Exception {
        var restarted = initial == QuicConnection.QuicVersion.V1 ? QuicConnection.QuicVersion.V2 : QuicConnection.QuicVersion.V1;
        var trace = new KwikVersionTrace(restarted, Role.Server);
        var supported = List.of(wireVersion(restarted), wireVersion(initial));
        var manager = new NetManager();
        var initialized = new AtomicBoolean();
        try (var socket = new VersionNegotiationSocket(0); var server = KwikTransportPeer.openSingleVersion(socket, restarted, parameters -> parameters.setVersionInformation(new TransportParameters.VersionInformation(wireVersion(restarted), supported)), trace)) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, peer) -> new ApplicationProtocolConnection() {
            });
            server.start();
            var failure = assertThrows(ExecutionException.class, () -> manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), config(initial, false)).get(6, TimeUnit.SECONDS));
            assertEquals(0x11, assertInstanceOf(QuicException.class, failure.getCause()).getErrorCode());
            assertEquals(wireVersion(initial).getId(), socket.firstVersion.get(2, TimeUnit.SECONDS));
            assertEquals(wireVersion(restarted).getId(), socket.restartedVersion.get(2, TimeUnit.SECONDS));
            trace.verify(wireVersion(restarted), supported, 0x11);
            assertFalse(initialized.get());
        } finally {
            manager.shutdown();
        }
    }

    private static final class VersionNegotiationSocket extends DatagramSocket {
        private final    int                        unused;
        private final    CompletableFuture<Integer> firstVersion     = new CompletableFuture<>();
        private final    CompletableFuture<Integer> restartedVersion = new CompletableFuture<>();
        private volatile boolean                    sentNegotiation;

        VersionNegotiationSocket(int unused) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.unused = unused;
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            super.receive(datagram);
            var header = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength());
            if (header.remaining() >= 5) {
                int flags = Byte.toUnsignedInt(header.get());
                int version = header.getInt();
                if (InitialPacket.isInitial(flags, version)) {
                    if (sentNegotiation) {
                        restartedVersion.complete(version);
                    } else {
                        firstVersion.complete(version);
                    }
                }
            }
        }

        @Override
        public void send(DatagramPacket datagram) throws IOException {
            var header = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength());
            if (header.remaining() >= 5 && (header.get() & 0x80) != 0 && header.getInt() == 0) {
                int start = datagram.getOffset();
                byte[] bytes = Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength());
                bytes[0] = (byte) (0x80 | unused);
                sentNegotiation = true;
                super.send(new DatagramPacket(bytes, bytes.length, datagram.getSocketAddress()));
            } else {
                super.send(datagram);
            }
        }
    }

    private static Version wireVersion(QuicConnection.QuicVersion version) {
        return version == QuicConnection.QuicVersion.V1 ? Version.QUIC_version_1 : Version.QUIC_version_2;
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void kwikClientReadsReplyAfterFin(QuicConnection.QuicVersion version) throws Exception {
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            exchangeWithNetaServer(version, socket, config(version, true), QuicTlsTestSupport.certificate()[0]);
        }
    }

    private void exchangeWithNetaServer(QuicConnection.QuicVersion version, DatagramSocket socket, QuicSoConfig settings, X509Certificate certificate) throws Exception {
        exchangeWithNetaServer(version, socket, settings, certificate, new NullLogger());
    }

    private void exchangeWithNetaServer(QuicConnection.QuicVersion version, DatagramSocket socket, QuicSoConfig settings, X509Certificate certificate, Logger logger) throws Exception {
        exchangeWithNetaServer(version, socket, settings, certificate, logger, false);
    }

    private void exchangeWithNetaServer(QuicConnection.QuicVersion version, DatagramSocket socket, QuicSoConfig settings, X509Certificate certificate, Logger logger, boolean grease) throws Exception {
        var manager = new NetManager();
        try {
            var received = new CompletableFuture<byte[]>();
            var initialized = new CompletableFuture<QuicChannel>();
            var receive = KwikStreamMessages.receive(received, RESPONSE);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                receive.config(ctx);
                initialized.complete((QuicChannel) ctx.getChannel());
            }, settings);
            if (logger instanceof HandshakeDoneLoss loss)
                KwikEndpoints.onConnection(listener, channel -> loss.keysDiscarded.complete(QuicTlsTestSupport.handshakeKeysMatchConfirmation(channel, true)));
            var peer = client(listener.getListenPort(), version, certificate).socketFactory(destination -> socket).logger(logger).build();
            try {
                if (grease) {
                    KwikTransportPeer.configureClientHelloExtensions(peer, extensions -> {
                        extensions.replaceAll(extension -> extension.getType() == 43 ? KwikTransportPeer.wireExtension(43, new byte[] { 4, 0x7a, 0x7a, 3, 4 }) : extension);
                        extensions.add(KwikTransportPeer.wireExtension(0x7a7a, new byte[0]));
                    });
                }
                if (logger instanceof HandshakeDoneLoss loss) {
                    loss.install(peer);
                }
                if (logger instanceof KwikFinishedProbe finished)
                    finished.install((QuicConnectionImpl) peer);
                if (logger instanceof KwikHandshakePrefix prefix) {
                    prefix.install((QuicConnectionImpl) peer, Role.Client);
                }
                if (logger instanceof KwikHandshakeFragments fragments) {
                    fragments.install((QuicConnectionImpl) peer);
                }
                if (socket instanceof RetryRecoverySocket recovery && recovery.retry) {
                    recovery.initialToken = new KwikInitialToken(wireVersion(version), "unknown-previous-server-token".getBytes(StandardCharsets.US_ASCII));
                }
                var streamBuffer = certificate.equals(largeCertificate) ? KwikHandshakeCryptoReceiver.installForLargeServerCertificate((QuicConnectionImpl) peer) : null;
                peer.connect();
                if (logger instanceof KwikHandshakeAckProbe ackProbe) {
                    ackProbe.verify();
                }
                if (streamBuffer != null) {
                    assertFalse(streamBuffer.hasDeferredFrames(), "undelivered protected Handshake CRYPTO frames");
                }
                assertEquals(version, peer.getQuicVersion());
                assertEquals(certificate, peer.getServerCertificateChain().get(0));
                var stream = peer.createStream(true);
                stream.getOutputStream().write(REQUEST);
                stream.getOutputStream().close();
                assertArrayEquals(REQUEST, received.get(5, TimeUnit.SECONDS));
                assertArrayEquals(RESPONSE, stream.getInputStream().readAllBytes());
                if (logger instanceof HandshakeDoneLoss loss) {
                    loss.delivered.get(5, TimeUnit.SECONDS);
                }
                initialized.get(5, TimeUnit.SECONDS).ping(3000).get(4, TimeUnit.SECONDS);
                if (logger instanceof HandshakeDoneLoss loss) {
                    loss.verify();
                }
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,sni", "V2,sni", "V1,groups", "V2,groups" })
    void acceptsOfferedEncryptedExtension(QuicConnection.QuicVersion version, String mode) throws Exception {
        var extension = mode.equals("sni") ? KwikTransportPeer.wireExtension(0, new byte[0]) : KwikTransportPeer.wireExtension(10, new byte[] { 0, 4, 0x1a, 0x1a, 0, 0x1d });
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikTransportPeer.openWithEncryptedExtension(socket, version, extension, new NullLogger())) {
            exchangeWithNetaClient(version, socket, config(version, false), QuicTlsTestSupport.certificate()[0], server);
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void netaClientReadsReplyAfterFin(QuicConnection.QuicVersion version) throws Exception {
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            var settings = config(version, false);
            settings.getSslConfig().setSniHostName(null);
            exchangeWithNetaClient(version, socket, settings, QuicTlsTestSupport.serverConfig());
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,0", "V1,1", "V1,7", "V1,8", "V1,20", "V2,0", "V2,1", "V2,7", "V2,8", "V2,20" })
    void clientInitialDestinationIdHasIndependentMinimum(QuicConnection.QuicVersion version, int length) throws Exception {
        var first = new CompletableFuture<InitialPacket>();
        var trace = new NullLogger() {
            @Override
            public void received(Instant time, int datagram, QuicPacket packet) {
                if (packet instanceof InitialPacket initial) {
                    first.complete(initial);
                }
            }
        };
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            var settings = config(version, false).setConnectionIdLength(length);
            exchangeWithTracedServer(version, socket, settings, QuicTlsTestSupport.certificate()[0], trace);
            var initial = first.get(2, TimeUnit.SECONDS);
            assertEquals(length, initial.getSourceConnectionId().length);
            assertEquals(Math.max(8, length), initial.getDestinationConnectionId().length);
        }
    }

    private void exchangeWithTracedServer(QuicConnection.QuicVersion version, DatagramSocket socket, QuicSoConfig settings, X509Certificate certificate, Logger trace) throws Exception {
        var peer = server(socket, version, trace);
        try {
            exchangeWithNetaClient(version, socket, settings, certificate, peer);
        } finally {
            closeTestServer(peer);
        }
    }

    private void exchangeWithNetaClient(QuicConnection.QuicVersion version, DatagramSocket socket, QuicSoConfig settings, SslCertConfig peerTls) throws Exception {
        var server = KwikEndpoints.serverWithRetryClock(socket, version, new NullLogger(), peerTls);
        try {
            exchangeWithNetaClient(version, socket, settings, peerTls.getCertChainDirect()[0], server);
        } finally {
            closeTestServer(server);
        }
    }

    private void exchangeWithNetaClient(QuicConnection.QuicVersion version, DatagramSocket socket, QuicSoConfig settings, X509Certificate certificate, ServerConnector server) throws Exception {
        exchangeWithNetaClient(version, socket, settings, certificate, server, null);
    }

    private void exchangeWithNetaClient(QuicConnection.QuicVersion version, DatagramSocket socket, QuicSoConfig settings, X509Certificate certificate, ServerConnector server, UnsentAckProbe probe) throws Exception {
        var manager = new NetManager();
        try {
            var request = new CompletableFuture<byte[]>();
            server.registerApplicationProtocol(ALPN, (protocol, connection) -> new ApplicationProtocolConnection() {
                @Override
                public void acceptPeerInitiatedStream(QuicStream stream) {
                    try {
                        assertEquals(version, connection.getQuicVersion());
                        byte[] input = stream.getInputStream().readAllBytes();
                        stream.getOutputStream().write(RESPONSE);
                        stream.getOutputStream().close();
                        request.complete(input);
                    } catch (IOException | AssertionError e) {
                        request.completeExceptionally(e);
                    }
                }
            });
            server.start();
            if (probe != null) {
                var invalid = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> fail("Invalid handshake reached the application"), settings);
                probe.verifyClose();
                assertThrows(ExecutionException.class, () -> invalid.get(5, TimeUnit.SECONDS));
            }
            var response = new CompletableFuture<byte[]>();
            var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), KwikStreamMessages.receive(response, null), settings).get(6, TimeUnit.SECONDS);
            assertEquals("TLSv1.3", channel.getSslContext().getProtocol());
            assertEquals(ALPN, channel.getSslContext().getApplicationProtocol());
            assertEquals(certificate, channel.getSslContext().getPeerCertificates()[0]);
            channel.sendData(QuicMessage.of(channel.allocateBidiStreamId(), ByteBuf.wrap(REQUEST), true)).get(5, TimeUnit.SECONDS);
            assertArrayEquals(REQUEST, request.get(5, TimeUnit.SECONDS));
            assertArrayEquals(RESPONSE, response.get(5, TimeUnit.SECONDS));
            channel.ping(3000).get(4, TimeUnit.SECONDS);
            channel.close().get(4, TimeUnit.SECONDS);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,Initial", "true,V2,Initial", "false,V1,Initial", "false,V2,Initial", "true,V1,Handshake", "true,V2,Handshake", "false,V1,Handshake", "false,V2,Handshake" })
    void unsentHandshakeAcknowledgmentClosesConnection(boolean netaServer, QuicConnection.QuicVersion version, EncryptionLevel level) throws Exception {
        rejectsUnsentHandshakeAck(netaServer, version, level, 1_000_000L);
    }

    private void rejectsUnsentHandshakeAck(boolean netaServer, QuicConnection.QuicVersion version, EncryptionLevel level, long acknowledged) throws Exception {
        var settings = config(version, netaServer);
        var cert = QuicTlsTestSupport.certificate()[0];
        var manager = new NetManager();
        try (var probe = new UnsentAckProbe(wireVersion(version), level, acknowledged)) {
            if (netaServer) {
                var echoed = new CompletableFuture<byte[]>();
                var initialized = new AtomicBoolean();
                var receive = KwikStreamMessages.receive(echoed, RESPONSE);
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    initialized.set(true);
                    receive.config(ctx);
                }, settings);
                var first = client(listener.getListenPort(), version, cert).socketFactory(destination -> probe.socket()).logger(probe).build();
                try {
                    probe.install((QuicConnectionImpl) first, Role.Client);
                    try {
                        first.connect();
                    } catch (java.net.ConnectException ignored) {
                        // Kwik can complete its local TLS state before Neta rejects the ACK.
                    }
                    probe.verifyClose();
                    assertFalse(initialized.get());
                } finally {
                    first.close();
                }
                var next = client(listener.getListenPort(), version, cert).build();
                try {
                    next.connect();
                    var stream = next.createStream(true);
                    stream.getOutputStream().write(REQUEST);
                    stream.getOutputStream().close();
                    assertArrayEquals(RESPONSE, stream.getInputStream().readAllBytes());
                    assertArrayEquals(REQUEST, echoed.get(5, TimeUnit.SECONDS));
                } finally {
                    next.close();
                }
            } else {
                var first = new AtomicBoolean(true);
                try (var server = KwikTransportPeer.open(probe.socket(), version, (handler, parameters) -> {
                    if (first.getAndSet(false)) {
                        probe.install((QuicConnectionImpl) handler, Role.Server);
                    } else {
                        probe.socket().setDeferred(false);
                    }
                }, probe)) {
                    exchangeWithNetaClient(version, probe.socket(), settings, cert, server, probe);
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,Initial", "V2,Initial", "V1,Handshake", "V2,Handshake" })
    void clientRejectsUnsentAckThenAcceptsConfirmedAck(QuicConnection.QuicVersion version, EncryptionLevel level) throws Exception {
        var settings = config(version, false);
        var cert = QuicTlsTestSupport.certificate()[0];
        try (var invalid = new UnsentAckProbe(wireVersion(version), level, 1_000_000L); var valid = new ConfirmedAckProbe(wireVersion(version), level, invalid)) {
            var attempts = new AtomicInteger();
            try (var server = KwikTransportPeer.open(invalid.socket(), version, (handler, parameters) -> {
                var peer = (QuicConnectionImpl) handler;
                int attempt = attempts.getAndIncrement();
                if (attempt == 0) {
                    invalid.install(peer, Role.Server);
                } else if (attempt == 1) {
                    invalid.followup = valid;
                    valid.install(peer, Role.Server);
                }
            }, invalid)) {
                exchangeWithNetaClient(version, invalid.socket(), settings, cert, server, invalid);
                valid.verify();
                assertEquals(2, attempts.get());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,Initial,true", "V2,Initial,true", "V1,Handshake,true", "V2,Handshake,true", "V1,Initial,false", "V2,Initial,false", "V1,Handshake,false", "V2,Handshake,false" })
    void serverChecksAcknowledgedHandshakePacketNumbers(QuicConnection.QuicVersion version, EncryptionLevel level, boolean valid) throws Exception {
        if (valid) {
            try (var probe = new ConfirmedAckProbe(wireVersion(version), level, null)) {
                exchangeWithHandshakeAckProbe(true, version, probe);
            }
        } else {
            rejectsUnsentHandshakeAck(true, version, level, 1L << 40);
        }
    }

    private static final class ConfirmedAckProbe extends KwikHandshakeAckProbe {
        private long carrier;

        ConfirmedAckProbe(Version version, EncryptionLevel level, UnsentAckProbe transport) throws IOException {
            super(version, level, transport);
        }

        @Override
        void reserveProbeNumbers(long first) {
            carrier = first;
        }

        @Override
        void sendProbes() throws Exception {
            send(protect(carrier, peerAckCarrier()));
        }

        @Override
        void inspectProbeAck(long packetNumber, AckFrame ack) {
            if (acknowledges(ack, carrier)) {
                finishReplay();
            }
        }
    }

    private static final class UnsentAckProbe extends KwikHandshakeAckProbe {
        private final CompletableFuture<ConnectionCloseFrame> close = new CompletableFuture<>();
        private final long                                    acknowledged;
        private       long                                    number;
        private       boolean                                 injected;
        volatile      ConfirmedAckProbe                       followup;

        UnsentAckProbe(Version version, EncryptionLevel level, long acknowledged) throws IOException {
            super(version, level);
            this.acknowledged = acknowledged;
        }

        @Override
        void reserveProbeNumbers(long first) {
            number = first;
        }

        @Override
        void sendProbes() throws Exception {
            send(protect(number, acknowledged));
            injected = true;
        }

        @Override
        void inspectProbeAck(long carrier, AckFrame ack) {
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            if (followup == null) {
                super.sent(time, packets);
            } else {
                followup.sent(time, packets);
            }
        }

        private final KwikTransportCloseTrace closeWire = new KwikTransportCloseTrace();
        private       Long                    closeTrigger;

        @Override
        public void decrypted(String label, byte[] payload) {
            closeWire.decrypted(label, payload);
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            Long trigger = closeWire.takeTrigger();
            if (followup != null) {
                followup.received(time, datagram, packet);
                return;
            }
            if (!injected) {
                super.received(time, datagram, packet);
                return;
            }
            for (var frame : packet.getFrames()) {
                if (frame instanceof ConnectionCloseFrame closing && closing.getFrameType() == 0x1c) {
                    if (close.isDone()) {
                        continue;
                    }
                    closeTrigger = trigger;
                    close.complete(closing);
                }
            }
        }

        void verifyClose() throws Exception {
            try {
                var frame = close.get(4, TimeUnit.SECONDS);
                assertEquals(0x0aL, frame.getErrorCode());
                assertEquals(Long.valueOf(2), closeTrigger);
            } catch (Exception | AssertionError failure) {
                throw new AssertionError(state(), failure);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,Initial", "true,V2,Initial", "false,V1,Initial", "false,V2,Initial", "true,V1,Handshake", "true,V2,Handshake", "false,V1,Handshake", "false,V2,Handshake" })
    void reorderedHandshakeAcksArePrunedAfterConfirmation(boolean netaServer, QuicConnection.QuicVersion version, EncryptionLevel level) throws Exception {
        try (var probe = new KwikReorderedAckProbe(wireVersion(version), level)) {
            exchangeWithHandshakeAckProbe(netaServer, version, probe);
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,Initial", "true,V2,Initial", "false,V1,Initial", "false,V2,Initial", "true,V1,Handshake", "true,V2,Handshake", "false,V1,Handshake", "false,V2,Handshake" })
    void handshakeAckRangesStayBounded(boolean netaServer, QuicConnection.QuicVersion version, EncryptionLevel level) throws Exception {
        try (var probe = new KwikAckRangeLimitProbe(wireVersion(version), level)) {
            exchangeWithHandshakeAckProbe(netaServer, version, probe);
        }
    }

    private void exchangeWithHandshakeAckProbe(boolean netaServer, QuicConnection.QuicVersion version, KwikHandshakeAckProbe probe) throws Exception {
        var settings = config(version, netaServer);
        var certificate = QuicTlsTestSupport.certificate()[0];
        if (netaServer) {
            exchangeWithNetaServer(version, probe.socket(), settings, certificate, probe);
        } else {
            var server = KwikTransportPeer.open(probe.socket(), version, (handler, parameters) -> probe.install((QuicConnectionImpl) handler, Role.Server), probe);
            try {
                try {
                    exchangeWithNetaClient(version, probe.socket(), settings, certificate, server);
                } catch (Exception failure) {
                    throw new AssertionError(probe.state(), failure);
                }
            } finally {
                closeTestServer(server);
            }
        }
        probe.verify();
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V1,false", "V2,true", "V2,false" })
    void earlyProtectedPacketsWaitForTlsCompletion(QuicConnection.QuicVersion version, boolean netaServer) throws Exception {
        var trace = new KwikFinishedProbe(wireVersion(version), netaServer ? Role.Client : Role.Server);
        var certificate = QuicTlsTestSupport.certificate()[0];
        try (var socket = trace.socket()) {
            if (netaServer) {
                exchangeWithNetaServer(version, socket, config(version, true), certificate, trace);
            } else {
                try (var server = KwikTransportPeer.open(socket, version, (handler, params) -> trace.install((QuicConnectionImpl) handler), trace)) {
                    exchangeWithNetaClient(version, socket, config(version, false), certificate, server);
                }
            }
            trace.verify();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V1,false", "V2,true", "V2,false" })
    void authenticatesSecondCoalescedInitialIndependently(QuicConnection.QuicVersion version, boolean netaServer) throws Exception {
        retainedInitialExchange(version, netaServer, KwikRetainedInitialProbe.Scenario.COALESCED);
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V1,false", "V2,true", "V2,false" })
    void initialNumbersWrapAfterHelloBeforeHandshakeKeysAreRetired(QuicConnection.QuicVersion version, boolean netaServer) throws Exception {
        retainedInitialExchange(version, netaServer, KwikRetainedInitialProbe.Scenario.WRAP);
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,DUPLICATE", "V1,false,DUPLICATE", "V2,true,DUPLICATE", "V2,false,DUPLICATE", "V1,true,EXTRA", "V1,false,EXTRA", "V2,true,EXTRA", "V2,false,EXTRA" })
    void retainedInitialKeysEnforceCryptoEnd(QuicConnection.QuicVersion version, boolean netaServer, KwikRetainedInitialProbe.Scenario scenario) throws Exception {
        retainedInitialExchange(version, netaServer, scenario);
    }

    private void retainedInitialExchange(QuicConnection.QuicVersion version, boolean netaServer, KwikRetainedInitialProbe.Scenario scenario) throws Exception {
        var trace = new KwikRetainedInitialProbe(wireVersion(version), netaServer ? Role.Client : Role.Server, scenario);
        var settings = config(version, netaServer);
        var certificate = QuicTlsTestSupport.certificate()[0];
        try (var udp = trace.socket()) {
            if (scenario == KwikRetainedInitialProbe.Scenario.EXTRA) {
                rejectsExtraInitialByte(version, netaServer, trace);
            } else if (netaServer) {
                exchangeWithNetaServer(version, udp, settings, certificate, trace);
            } else {
                try (var server = KwikTransportPeer.open(udp, version, parameters -> {
                }, trace)) {
                    exchangeWithNetaClient(version, udp, settings, certificate, server);
                }
            }
            assertTrue(trace.isComplete(), scenario.toString());
        }
    }

    private void rejectsExtraInitialByte(QuicConnection.QuicVersion version, boolean netaServer, KwikRetainedInitialProbe trace) throws Exception {
        var manager = new NetManager();
        var initialized = new AtomicBoolean();
        var settings = config(version, netaServer);
        try {
            if (netaServer) {
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> initialized.set(true), settings);
                var peer = client(listener.getListenPort(), version).socketFactory(dst -> trace.socket()).logger(trace).build();
                try {
                    // The client can finish TLS locally before receiving the server's transport close.
                    try {
                        peer.connect();
                    } catch (IOException closedDuringConnect) {
                        if (!trace.hasClose())
                            throw closedDuringConnect;
                    }
                    trace.awaitClose();
                } finally {
                    peer.close();
                }
            } else {
                try (var server = KwikTransportPeer.open(trace.socket(), version, parameters -> {
                }, trace)) {
                    server.registerApplicationProtocol(ALPN, (protocol, peer) -> new ApplicationProtocolConnection() {
                    });
                    server.start();
                    var future = manager.connectAsync(trace.socket().getLocalSocketAddress(), ctx -> initialized.set(true), settings);
                    var failure = assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
                    assertEquals(10, assertInstanceOf(QuicException.class, failure.getCause()).getErrorCode());
                }
            }
            var closing = trace.awaitClose();
            assertTrue(closing.hasTransportError());
            assertEquals(10, closing.getErrorCode());
            assertFalse(initialized.get());
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,2", "V2,2", "V1,5", "V2,5" })
    void acknowledgedInitialStillTriggersBackedOffProbes(QuicConnection.QuicVersion version, int releaseAt) throws Exception {
        var gate = new KwikInitialProbeBackoff(wireVersion(version), releaseAt);
        try (var socket = gate.socket(); var server = KwikTransportPeer.open(socket, version, (handler, parameters) -> gate.install((QuicConnectionImpl) handler), gate)) {
            exchangeWithNetaClient(version, socket, config(version, false), QuicTlsTestSupport.certificate()[0], server);
            gate.verify();
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,Initial", "true,V2,Initial", "false,V1,Initial", "false,V2,Initial", "true,V1,Handshake", "true,V2,Handshake", "false,V1,Handshake", "false,V2,Handshake" })
    void peerWaitsForHandshakeAckBeforeSendingRestOfFlight(boolean netaServer, QuicConnection.QuicVersion version, EncryptionLevel level) throws Exception {
        var prefix = new KwikHandshakePrefix(wireVersion(version), level);
        var settings = config(version, netaServer);
        var cert = QuicTlsTestSupport.certificate()[0];
        try (var socket = prefix.socket()) {
            if (netaServer) {
                exchangeWithNetaServer(version, socket, settings, cert, prefix);
            } else {
                var server = KwikTransportPeer.open(socket, version, (handler, parameters) -> prefix.install((QuicConnectionImpl) handler, Role.Server), prefix);
                try {
                    exchangeWithNetaClient(version, socket, settings, cert, server);
                } finally {
                    closeTestServer(server);
                }
            }
            prefix.verify(netaServer);
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void handshakePrefixAckIncludesTimeWaitingForServerHello(QuicConnection.QuicVersion version) throws Exception {
        var prefix = new KwikHandshakePrefix(wireVersion(version), EncryptionLevel.Handshake);
        try (var socket = prefix.new DelayedServerInitialSocket(); var server = KwikTransportPeer.open(socket, version, (handler, parameters) -> prefix.install((QuicConnectionImpl) handler, Role.Server), prefix)) {
            exchangeWithNetaClient(version, socket, config(version, false), QuicTlsTestSupport.certificate()[0], server);
            prefix.verify(false);
            socket.verifyDelay();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    void netaClientOnlyAcknowledgesTokenlessServerInitial(QuicConnection.QuicVersion version, boolean retry) throws Exception {
        var prefix = new KwikHandshakePrefix(wireVersion(version), EncryptionLevel.Initial, true);
        try (var socket = prefix.socket()) {
            var server = KwikTransportPeer.openHandshakePeer(socket, version, (handler, parameters) -> prefix.install((QuicConnectionImpl) handler, Role.Server), prefix, retry);
            try {
                exchangeWithNetaClient(version, socket, config(version, false), QuicTlsTestSupport.certificate()[0], server);
                prefix.verify(false);
                prefix.verifyServerInitialToken(retry);
            } finally {
                closeTestServer(server);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,IN_ORDER", "V2,true,IN_ORDER", "V1,false,IN_ORDER", "V2,false,IN_ORDER", "V1,true,REORDERED", "V2,true,REORDERED", "V1,false,REORDERED", "V2,false,REORDERED", "V1,true,OVERLAPPING", "V2,true,OVERLAPPING", "V1,false,OVERLAPPING", "V2,false,OVERLAPPING", "V1,true,RECOVERED", "V2,true,RECOVERED", "V1,false,RECOVERED", "V2,false,RECOVERED" })
    void fragmentedHandshakeExchangesDataAfterReorderOverlapOrLoss(QuicConnection.QuicVersion version, boolean netaServer, KwikHandshakeFragments.Flight flight) throws Exception {
        try (var fragments = new KwikHandshakeFragments(wireVersion(version), flight)) {
            var settings = config(version, netaServer);
            var certificate = QuicTlsTestSupport.certificate()[0];
            if (netaServer) {
                exchangeWithNetaServer(version, fragments.socket(), settings, certificate, fragments);
            } else {
                var server = KwikTransportPeer.open(fragments.socket(), version, (handler, parameters) -> fragments.install((QuicConnectionImpl) handler), fragments);
                try {
                    exchangeWithNetaClient(version, fragments.socket(), settings, certificate, server);
                } finally {
                    closeTestServer(server);
                }
            }
            fragments.verify();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,false", "V2,true,false", "V1,false,false", "V2,false,false", "V1,true,true", "V2,true,true", "V1,false,true", "V2,false,true" })
    void authenticatedHandshakeReservedBitsCloseConnection(QuicConnection.QuicVersion version, boolean netaServer, boolean retry) throws Exception {
        var wire = wireVersion(version);
        var audit = new RetryRecoverySocket(wire, netaServer, retry, true);
        var initialized = new AtomicBoolean();
        var manager = new NetManager();
        try (var fragments = new KwikHandshakeFragments(wire, audit) {
            @Override
            public void secret(String label, byte[] value) {
                audit.captureHandshakeKey(label, value);
            }
        }) {
            if (netaServer) {
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> initialized.set(true), config(version, true));
                var client = client(listener.getListenPort(), version).socketFactory(dst -> audit).logger(fragments).build();
                try {
                    fragments.install((QuicConnectionImpl) client);
                    if (retry)
                        audit.initialToken = new KwikInitialToken(wire, new byte[] { 42 });
                    try {
                        client.connect();
                    } catch (java.net.ConnectException closed) {
                        // Kwik can process the rejection before returning from connect.
                    }
                    fragments.verifyTransportClose(10, 0);
                } finally {
                    client.close();
                }
            } else {
                var server = KwikTransportPeer.openHandshakePeer(audit, version, (handler, params) -> {
                    fragments.install((QuicConnectionImpl) handler);
                }, fragments, retry);
                try {
                    server.registerApplicationProtocol(ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                    });
                    server.start();
                    var future = manager.connectAsync(audit.getLocalSocketAddress(), ctx -> initialized.set(true), config(version, false));
                    var error = assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
                    assertEquals(10, assertInstanceOf(QuicException.class, error.getCause()).getErrorCode());
                    fragments.verifyTransportClose(10, 0);
                } finally {
                    KwikEndpoints.closeTestServer(server);
                }
            }
            assertTrue(audit.corruptedHandshake);
            assertFalse(initialized.get());
            if (retry) {
                assertTrue(audit.usedRetryToken);
                assertEquals(!netaServer, audit.corruptedRetry);
                if (!netaServer)
                    assertTrue(audit.repeatedOriginal);
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,false", "V2,true,false", "V1,false,false", "V2,false,false", "V1,true,true", "V2,true,true", "V1,false,true", "V2,false,true" })
    void recoversUnauthenticatedReservedBitsInHandshake(QuicConnection.QuicVersion version, boolean netaServer, boolean retry) throws Exception {
        var wire = wireVersion(version);
        var audit = new RetryRecoverySocket(wire, netaServer, retry, false);
        try (var fragments = new KwikHandshakeFragments(wire, audit)) {
            var certificate = QuicTlsTestSupport.certificate()[0];
            if (netaServer) {
                exchangeWithNetaServer(version, audit, config(version, true), certificate, fragments);
            } else {
                try (var server = KwikTransportPeer.openHandshakePeer(audit, version, (handler, parameters) -> fragments.install((QuicConnectionImpl) handler), fragments, retry)) {
                    exchangeWithNetaClient(version, audit, config(version, false), certificate, server);
                }
            }
            fragments.verify();
            assertTrue(audit.corruptedHandshake);
            if (retry) {
                assertTrue(audit.usedRetryToken);
                assertEquals(!netaServer, audit.corruptedRetry);
                if (!netaServer)
                    assertTrue(audit.repeatedOriginal);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void ignoresAuthenticatedLateInitialClose(QuicConnection.QuicVersion version, boolean netaServer) throws Exception {
        var wire = wireVersion(version);
        var audit = new LateInitialCloseSocket(wire, netaServer);
        try (var fragments = new KwikHandshakeFragments(wire, audit)) {
            var certificate = QuicTlsTestSupport.certificate()[0];
            if (netaServer) {
                exchangeWithNetaServer(version, audit, config(version, true), certificate, fragments);
            } else {
                try (var server = KwikTransportPeer.open(audit, version, (handler, parameters) -> fragments.install((QuicConnectionImpl) handler), fragments)) {
                    exchangeWithNetaClient(version, audit, config(version, false), certificate, server);
                }
            }
            fragments.verify();
            audit.injected.get(3, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,0", "V2,0", "V1,2", "V2,2" })
    void clientDiscardsInitialAfterSendingHandshake(QuicConnection.QuicVersion version, int drops) throws Exception {
        var wireVersion = wireVersion(version);
        var audit = new InitialDiscardSocket(wireVersion, drops);
        try (var fragments = new KwikHandshakeFragments(wireVersion, audit); var server = KwikTransportPeer.open(audit, version, (handler, parameters) -> fragments.install((QuicConnectionImpl) handler), fragments)) {
            exchangeWithNetaClient(version, audit, config(version, false), QuicTlsTestSupport.certificate()[0], server);
            fragments.verify();
            assertTrue(audit.sawHandshake);
            assertEquals(drops, audit.dropped.get());
            assertFalse(audit.sawLateInitial);
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,INITIAL,1", "V1,false,INITIAL,1", "V2,true,INITIAL,1", "V2,false,INITIAL,1", "V1,true,INITIAL,2", "V1,false,INITIAL,2", "V2,true,INITIAL,2", "V2,false,INITIAL,2", "V1,true,HANDSHAKE,1", "V1,false,HANDSHAKE,1", "V2,true,HANDSHAKE,1", "V2,false,HANDSHAKE,1", "V1,true,HANDSHAKE,2", "V1,false,HANDSHAKE,2", "V2,true,HANDSHAKE,2", "V2,false,HANDSHAKE,2", "V1,true,INITIAL,0", "V1,false,INITIAL,0", "V2,true,INITIAL,0", "V2,false,INITIAL,0" })
    void completesHandshakeAfterLostOrDelayedDatagrams(QuicConnection.QuicVersion version, boolean netaServer, HandshakeDatagram level, int drops) throws Exception {
        try (var socket = new HandshakeSocket(version, level, drops)) {
            var settings = config(version, netaServer);
            if (drops == 0) {
                settings.setTpMaxIdleTimeout(50);
            }
            if (netaServer) {
                exchangeWithNetaServer(version, socket, settings, QuicTlsTestSupport.certificate()[0]);
            } else {
                exchangeWithNetaClient(version, socket, settings, QuicTlsTestSupport.serverConfig());
            }
            assertEquals(drops + 1, socket.matched.get(), "expected a replacement or delayed handshake datagram");
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,V2,false", "V2,V1,false", "V1,V2,true", "V2,V1,true" })
    void serverNegotiatesCompatibleVersion(QuicConnection.QuicVersion original, QuicConnection.QuicVersion selected, boolean retry) throws Exception {
        var manager = new NetManager();
        var trace = new KwikApplicationPacketTrace() {
            @Override
            public synchronized void sent(Instant time, List<QuicPacket> packets) {
                for (var packet : packets) {
                    if (packet instanceof InitialPacket) {
                        assertTrue(packet.getPacketNumber() < OriginalVersionProbeSocket.EARLY_PROBE, "Kwik exhausted the Initial packet numbers below the probes");
                    }
                }
                super.sent(time, packets);
            }
        };
        try (var socket = new OriginalVersionProbeSocket(Version.of(original), Version.of(selected))) {
            var server = manager.bind(new InetSocketAddress("127.0.0.1", 0), KwikStreamExchange.echo(), config(selected, true).setStreamMode(QuicChannelMode.STREAM));
            var peer = (QuicClientConnectionImpl) client(server.getListenPort(), original).preferredVersion(selected).socketFactory(address -> socket).logger(trace).build();
            try {
                KwikTransportPeer.configureClientTransportParameters(peer, original, parameters -> parameters.setVersionInformation(new tech.kwik.core.impl.TransportParameters.VersionInformation(Version.of(original), List.of(Version.of(original), Version.of(selected)))));
                if (retry)
                    socket.setInitialToken(new byte[] { 1 });
                peer.connect();
                assertEquals(selected, peer.getQuicVersion());
                assertEquals(retry ? 1 : 0, socket.getRetryCount());
                assertTrue(socket.hasProbeAcknowledgment());
                trace.awaitReceived(HandshakeDoneFrame.class::isInstance);
                int count = socket.getInitialCount();
                socket.sendLateProbe();
                trace.sendAndAwaitAck(peer, new PingFrame());
                var stream = peer.createStream(true);
                stream.getOutputStream().write("version\n".getBytes(StandardCharsets.US_ASCII));
                stream.getOutputStream().flush();
                assertArrayEquals("version\n".getBytes(StandardCharsets.US_ASCII), stream.getInputStream().readNBytes(8));
                Thread.sleep(100);
                assertEquals(count, socket.getInitialCount());
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,V2,false", "V2,V1,false", "V1,V2,true", "V2,V1,true" })
    void clientNegotiatesCompatibleVersion(QuicConnection.QuicVersion original, QuicConnection.QuicVersion selected, boolean retry) throws Exception {
        var trace = new TransportParameterTrace(original, Role.Client, false);
        try (var socket = new CompatibleRetrySocket(Version.of(original), Version.of(selected), retry); var server = KwikTransportPeer.openPreferredVersions(socket, () -> Version.of(selected), trace, retry)) {
            exchangeWithNetaClient(selected, socket, config(original, false), QuicTlsTestSupport.certificate()[0], server);
            var info = trace.awaitParameters(3).getVersionInformation();
            assertEquals(Version.of(original), info.getChosenVersion());
            assertTrue(info.getOtherVersions().contains(Version.of(selected)));
            assertEquals(retry, socket.preserved);
        }
    }

    private static final class CompatibleRetrySocket extends DatagramSocket {
        private final    Version       original;
        private final    Version       selected;
        private final    boolean       retry;
        private volatile InitialPacket previous;
        private volatile RetryPacket   issued;
        private volatile boolean       preserved;

        CompatibleRetrySocket(Version original, Version selected, boolean retry) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.original = original;
            this.selected = selected;
            this.retry = retry;
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            while (true) {
                super.receive(datagram);
                if (!retry || preserved)
                    return;
                var header = findLevel(datagram, original, HandshakeDatagram.INITIAL);
                if (header == null)
                    return;
                byte[] destination = new byte[Byte.toUnsignedInt(header.get())];
                header.get(destination);
                try {
                    var log = new NullLogger();
                    var keys = new ConnectionSecrets(new VersionHolder(original), Role.Server, null, log);
                    keys.computeInitialKeys(destination);
                    var packet = new InitialPacket(original);
                    var copy = Arrays.copyOfRange(datagram.getData(), datagram.getOffset(), datagram.getOffset() + datagram.getLength());
                    packet.parse(ByteBuffer.wrap(copy), keys.getPeerAead(EncryptionLevel.Initial), previous == null ? 0 : previous.getPacketNumber(), log, 0);
                    if (previous == null) {
                        assertTrue(packet.getToken() == null || packet.getToken().length == 0);
                        previous = packet;
                        byte[] wrong = new RetryPacket(selected, new byte[8], packet.getSourceConnectionId(), destination, new byte[] { 1 }).generatePacketBytes(null);
                        super.send(new DatagramPacket(wrong, wrong.length, datagram.getSocketAddress()));
                        datagram.setLength(capacity);
                        continue;
                    }
                    assertArrayEquals(previous.getSourceConnectionId(), packet.getSourceConnectionId());
                    assertTrue(packet.getPacketNumber() > previous.getPacketNumber());
                    assertArrayEquals(hello(previous), hello(packet));
                    if (issued == null) {
                        assertArrayEquals(previous.getDestinationConnectionId(), destination);
                        assertTrue(packet.getToken() == null || packet.getToken().length == 0);
                        previous = packet;
                    } else {
                        assertArrayEquals(issued.getDestinationConnectionId(), packet.getSourceConnectionId());
                        assertArrayEquals(issued.getSourceConnectionId(), destination);
                        assertFalse(Arrays.equals(previous.getDestinationConnectionId(), destination));
                        assertArrayEquals(issued.getRetryToken(), packet.getToken());
                        preserved = true;
                    }
                    return;
                } catch (Exception e) {
                    throw new IOException(e);
                }
            }
        }

        @Override
        public void send(DatagramPacket datagram) throws IOException {
            var wire = bytes(datagram);
            if (wire.remaining() >= 7 && (wire.get(0) & 0x80) != 0) {
                assertNotEquals(0, wire.getInt(1), "unexpected Version Negotiation restart");
            }
            if (containsLevel(datagram, original, HandshakeDatagram.RETRY)) {
                try {
                    var body = wire;
                    body.put(0, (byte) (body.get(0) | 15));
                    var packet = new RetryPacket(original);
                    byte[] originalId = previous.getDestinationConnectionId();
                    resignRetry(body, originalId);
                    packet.parse(body.duplicate().rewind(), null, 0, new NullLogger(), 0);
                    assertTrue(packet.validateIntegrityTag(originalId));
                    issued = packet;
                } catch (Exception e) {
                    throw new IOException(e);
                }
            }
            super.send(datagram);
        }

        private void resignRetry(ByteBuffer packet, byte[] originalDestinationId) throws Exception {
            // RFC 9001 §5.8 and RFC 9369 §3.3.3 use different fixed AEAD inputs.
            boolean v2 = original.equals(Version.of(QuicConnection.QuicVersion.V2));
            var hex = HexFormat.of();
            byte[] key = hex.parseHex(v2 ? "8fb4b01b56ac48e260fbcbcead7ccc92" : "be0c690b9f66575a1d766b54e368c84e");
            byte[] nonce = hex.parseHex(v2 ? "d86969bc2d7c6d9990efb04a" : "461599d35d632bf2239825bb");
            var cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, nonce));
            cipher.updateAAD(new byte[] { (byte) originalDestinationId.length });
            cipher.updateAAD(originalDestinationId);
            int tagOffset = packet.limit() - 16;
            cipher.updateAAD(packet.duplicate().limit(tagOffset));
            packet.position(tagOffset).put(cipher.doFinal());
        }

        private static ByteBuffer bytes(DatagramPacket datagram) {
            return ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength()).slice();
        }

        private static byte[] hello(InitialPacket packet) {
            var data = packet.getFrames().stream().filter(CryptoFrame.class::isInstance).map(CryptoFrame.class::cast).filter(crypto -> crypto.getOffset() == 0).findFirst().orElseThrow().getStreamData();
            assertEquals(1, data[0]);
            assertEquals(data.length - 4, ByteBuffer.wrap(data).getInt() & 0xffffff);
            return data;
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    void largeClientHelloFitsBasePathWithAndWithoutRetry(QuicConnection.QuicVersion version, boolean retry) throws Exception {
        var settings = config(version, false).setConnectionIdLength(20);
        String[] protocols = new String[65];
        for (int i = 0; i < protocols.length - 1; i++) {
            protocols[i] = "protocol-" + i + "-" + "a".repeat(80);
        }
        protocols[protocols.length - 1] = ALPN;
        settings.getSslConfig().setAppProtocol(protocols);
        var sizes = new java.util.concurrent.ConcurrentLinkedQueue<Integer>();
        var retries = new AtomicInteger();
        var logger = new LargeHelloLogger();
        var wire = wireVersion(version);
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)) {
            @Override
            public void receive(DatagramPacket packet) throws IOException {
                super.receive(packet);
                if (containsLevel(packet, wire, HandshakeDatagram.INITIAL))
                    sizes.add(packet.getLength());
            }

            @Override
            public void send(DatagramPacket packet) throws IOException {
                if (containsLevel(packet, wire, HandshakeDatagram.RETRY))
                    retries.incrementAndGet();
                super.send(packet);
            }
        }; var server = KwikTransportPeer.openForLargeHello(socket, version, logger, retry, logger::install)) {
            exchangeWithNetaClient(version, socket, settings, QuicTlsTestSupport.certificate()[0], server);
            assertTrue(logger.offsets.size() >= 5, logger.offsets::toString);
            assertTrue(sizes.size() >= logger.offsets.size(), sizes::toString);
            assertTrue(sizes.stream().allMatch(size -> size == 1200), sizes::toString);
            assertEquals(retry, retries.get() > 0);
        }
    }

    private static final class LargeHelloLogger extends NullLogger {
        private final java.util.Set<Long> offsets = java.util.concurrent.ConcurrentHashMap.newKeySet();

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (!(packet instanceof InitialPacket))
                return;
            packet.getFrames().stream().filter(CryptoFrame.class::isInstance).map(CryptoFrame.class::cast).forEach(frame -> offsets.add(frame.getOffset()));
        }

        void install(QuicConnectionImpl connection) {
            var installed = new AtomicBoolean();
            KwikFixtureServer.filterReceived((tech.kwik.core.server.impl.ServerConnectionImpl) connection, packet -> {
                if (packet instanceof InitialPacket && installed.compareAndSet(false, true)) {
                    KwikHandshakeCryptoReceiver.installForLargeClientHello(connection);
                }
                return false;
            });
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void netaClientRecoversLostTokenBearingInitialAfterRetry(QuicConnection.QuicVersion version) throws Exception {
        try (var socket = new PostRetryInitialSocket(version); var server = KwikEndpoints.serverWithRetryClock(socket, version, new NullLogger())) {
            exchangeWithNetaClient(version, socket, config(version, false), QuicTlsTestSupport.certificate()[0], server);
            assertArrayEquals(socket.droppedToken.get(2, TimeUnit.SECONDS), socket.deliveredToken.get(2, TimeUnit.SECONDS));
        }
    }

    private static final class PostRetryInitialSocket extends DatagramSocket {
        private final Version                   version;
        private final CompletableFuture<byte[]> droppedToken   = new CompletableFuture<>();
        private final CompletableFuture<byte[]> deliveredToken = new CompletableFuture<>();

        PostRetryInitialSocket(QuicConnection.QuicVersion version) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.version = wireVersion(version);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            while (true) {
                super.receive(datagram);
                byte[] token = initialToken(datagram);
                if (token == null || token.length == 0) {
                    return;
                }
                if (!droppedToken.complete(token)) {
                    deliveredToken.complete(token);
                    return;
                }
                datagram.setLength(capacity);
            }
        }

        private byte[] initialToken(DatagramPacket datagram) throws IOException {
            var header = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength());
            if (header.remaining() < 7) {
                return null;
            }
            int flags = Byte.toUnsignedInt(header.get());
            int receivedVersion = header.getInt();
            if (receivedVersion != version.getId() || !InitialPacket.isInitial(flags, receivedVersion)) {
                return null;
            }
            if (datagram.getLength() < 1200) {
                throw new IOException("Undersized Initial UDP datagram: " + datagram.getLength());
            }
            try {
                skipConnectionIds(header);
                int tokenLength = VariableLengthInteger.parseInt(header);
                if (tokenLength > header.remaining()) {
                    throw new IOException("Truncated Initial token");
                }
                byte[] token = new byte[tokenLength];
                header.get(token);
                return token;
            } catch (InvalidIntegerEncodingException | IntegerTooLargeException | IllegalArgumentException | java.nio.BufferUnderflowException e) {
                throw new IOException("Cannot read token from Initial UDP datagram", e);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void completesHandshakeWithCertificateLargerThanInitialWindow(QuicConnection.QuicVersion version, boolean netaServer) throws Exception {
        var settings = config(version, netaServer);
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            if (netaServer) {
                settings.getSslConfig().setCertChainDirect(new X509Certificate[] { largeCertificate });
                exchangeWithNetaServer(version, socket, settings, largeCertificate);
            } else {
                var trust = KeyStore.getInstance("PKCS12");
                trust.load(null, null);
                trust.setCertificateEntry("localhost", largeCertificate);
                var trustFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trustFactory.init(trust);
                settings.getSslConfig().setTrustManagers(trustFactory.getTrustManagers());
                var peerTls = QuicTlsTestSupport.serverConfig();
                peerTls.setCertChainDirect(new X509Certificate[] { largeCertificate });
                exchangeWithNetaClient(version, socket, settings, peerTls);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,1", "V2,1", "V1,2", "V2,2" })
    void netaServerRecoversLargeHandshakeAfterDatagramLoss(QuicConnection.QuicVersion version, int drops) throws Exception {
        var settings = config(version, true);
        settings.getSslConfig().setCertChainDirect(new X509Certificate[] { largeCertificate });
        var audit = new AmplificationAudit();
        try (var socket = new HandshakeSocket(version, HandshakeDatagram.HANDSHAKE, drops, audit)) {
            exchangeWithNetaServer(version, socket, settings, largeCertificate);
            assertEquals(drops + 1, socket.matched.get(), "expected the configured datagram loss followed by handshake delivery");
            audit.verify();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void amplificationCreditResumesServerFlightWithNextHandshakeNumber(QuicConnection.QuicVersion version) throws Exception {
        var settings = config(version, true);
        settings.getSslConfig().setCertChainDirect(new X509Certificate[] { largeCertificate });
        try (var socket = new FeedbackGate(version)) {
            exchangeWithNetaServer(version, socket, settings, largeCertificate, socket.trace);
            socket.verify();
        }
    }

    private static final class FeedbackGate extends DatagramSocket {
        private final Version                 version;
        private final AmplificationAudit      audit             = new AmplificationAudit();
        private final List<DatagramPacket>    pending           = new ArrayList<>();
        private final CompletableFuture<Void> release           = new CompletableFuture<>();
        private       boolean                 initialSent;
        private       boolean                 releaseScheduled;
        private       int                     feedbackReleased;
        private       long                    lastBeforeRelease = -1;
        private       long                    firstAfterRelease = -1;
        private final Logger                  trace             = new NullLogger() {
            @Override
            public void received(Instant time, int datagram, QuicPacket packet) {
                if (packet instanceof HandshakePacket) {
                    recordHandshake(packet.getPacketNumber());
                }
            }
        };

        FeedbackGate(QuicConnection.QuicVersion version) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.version = wireVersion(version);
        }

        @Override
        public synchronized void send(DatagramPacket datagram) throws IOException {
            if (initialSent && !release.isDone()) {
                if (pending.size() == 32) {
                    throw new IOException("Handshake feedback queue full");
                }
                int start = datagram.getOffset();
                byte[] bytes = Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength());
                pending.add(new DatagramPacket(bytes, bytes.length, datagram.getSocketAddress()));
                return;
            }
            initialSent = true;
            sendOnWire(datagram);
        }

        private void sendOnWire(DatagramPacket datagram) throws IOException {
            audit.sent(datagram.getLength(), containsLevel(datagram, version, HandshakeDatagram.HANDSHAKE));
            super.send(datagram);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            super.receive(datagram);
            audit.received(datagram.getLength());
            scheduleRelease();
        }

        private synchronized void scheduleRelease() {
            if (!releaseScheduled) {
                releaseScheduled = true;
                CompletableFuture.delayedExecutor(150, TimeUnit.MILLISECONDS).execute(this::releaseFeedback);
            }
        }

        private synchronized void releaseFeedback() {
            if (isClosed()) {
                return;
            }
            try {
                for (var datagram : pending) {
                    sendOnWire(datagram);
                    feedbackReleased++;
                }
                pending.clear();
                release.complete(null);
            } catch (IOException e) {
                release.completeExceptionally(e);
            }
        }

        private synchronized void recordHandshake(long number) {
            if (!release.isDone()) {
                lastBeforeRelease = Math.max(lastBeforeRelease, number);
            } else if (firstAfterRelease < 0) {
                firstAfterRelease = number;
            }
        }

        void verify() throws Exception {
            release.get(2, TimeUnit.SECONDS);
            audit.verify();
            synchronized (this) {
                assertTrue(feedbackReleased > 0, "expected queued packets to resume the stalled handshake");
                assertTrue(lastBeforeRelease >= 0, "expected a protected Handshake packet while feedback was held");
                assertEquals(lastBeforeRelease + 1, firstAfterRelease, "packet numbers across feedback release");
            }
        }
    }

    private enum HandshakeDatagram {
        INITIAL(InitialPacket.class),
        HANDSHAKE(HandshakePacket.class),
        RETRY(RetryPacket.class);

        private final Class<?> packetType;

        HandshakeDatagram(Class<?> packetType) {
            this.packetType = packetType;
        }
    }

    private static final class RetryRecoverySocket extends KwikDeferredDatagramSocket {
        private final Version     version;
        private final boolean     netaServer;
        final         boolean     retry;
        private final boolean     authenticate;
        private       byte[]      originalDestination;
        private       byte[]      originalSource;
        private       RetryPacket validRetry;
        volatile      boolean     corruptedRetry;
        volatile      boolean     repeatedOriginal;
        volatile      boolean     usedRetryToken;
        volatile      boolean     corruptedHandshake;

        RetryRecoverySocket(Version version, boolean netaServer, boolean retry, boolean authenticate) throws IOException {
            super(true);
            this.version = version;
            this.netaServer = netaServer;
            this.retry = retry;
            this.authenticate = authenticate;
        }

        private volatile Aes128Gcm        signingKey;
        private          KwikInitialToken initialToken;

        void captureHandshakeKey(String label, byte[] value) {
            Role sender = netaServer ? Role.Client : Role.Server;
            if (label.equals(sender.name() + "HandshakeTrafficSecret: ")) {
                signingKey = new Aes128Gcm(version, sender, false, value, null, new NullLogger());
            }
        }

        private void signWithReservedBit(DatagramPacket datagram, int start, HandshakePacket original) throws IOException {
            try {
                assertNotNull(signingKey, "Kwik handshake key for the reserved-bit probe");
                var replacement = new HandshakePacket(version, original.getSourceConnectionId(), original.getDestinationConnectionId(), null) {
                    @Override
                    protected void generateFrameHeaderInvariant(ByteBuffer header) {
                        super.generateFrameHeaderInvariant(header);
                        header.put(0, (byte) (header.get(0) | 0x04));
                    }
                };
                replacement.addFrames(original.getFrames());
                replacement.setPacketNumber(32); // The reserved-bit probe uses its own nonce.
                byte[] encoded = replacement.generatePacketBytes(signingKey);
                assertEquals(original.getSize(), encoded.length);
                System.arraycopy(encoded, 0, datagram.getData(), start, encoded.length);
            } catch (Exception error) {
                throw new IOException("Cannot protect Handshake with nonzero reserved bits", error);
            }
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            super.receive(datagram);
            if (retry)
                inspectIncoming(datagram);
        }

        private synchronized void inspectIncoming(DatagramPacket datagram) throws IOException {
            if (netaServer) {
                if (containsLevel(datagram, version, HandshakeDatagram.RETRY))
                    validRetry = readRetry(datagram);
            } else {
                inspectInitial(datagram);
            }
        }

        @Override
        public synchronized void forward(DatagramPacket datagram) throws IOException {
            if (datagram == null)
                return;
            if (retry && netaServer) {
                if (initialToken != null)
                    datagram = initialToken.apply(datagram);
                inspectInitial(datagram);
            }
            if (retry && !netaServer && containsLevel(datagram, version, HandshakeDatagram.RETRY)) {
                var issued = readRetry(datagram);
                if (!corruptedRetry) {
                    byte[] bytes = datagram.getData();
                    bytes[datagram.getOffset() + datagram.getLength() - 1] ^= 1;
                    corruptedRetry = true;
                } else {
                    assertTrue(repeatedOriginal, "the client must retry with the original CIDs and no token");
                    validRetry = issued;
                }
            }
            if (!corruptedHandshake && !authenticate) {
                var header = findLevel(datagram, version, HandshakeDatagram.HANDSHAKE);
                if (header != null) {
                    int start = header.position() - 5;
                    datagram.getData()[start] ^= 0x04;
                    corruptedHandshake = true;
                }
            }
            super.forward(datagram);
        }

        @Override
        public synchronized void forward(DatagramPacket datagram, List<QuicPacket> packets) throws IOException {
            if (authenticate && !corruptedHandshake) {
                int start = datagram.getOffset();
                for (var packet : packets) {
                    if (packet instanceof HandshakePacket handshake) {
                        signWithReservedBit(datagram, start, handshake);
                        corruptedHandshake = true;
                        break;
                    }
                    start += packet.getSize();
                }
            }
            forward(datagram);
        }

        private void inspectInitial(DatagramPacket datagram) throws IOException {
            var header = findLevel(datagram, version, HandshakeDatagram.INITIAL);
            if (header == null)
                return;
            var destination = new byte[Byte.toUnsignedInt(header.get())];
            header.get(destination);
            var source = new byte[Byte.toUnsignedInt(header.get())];
            header.get(source);
            if (originalDestination == null) {
                originalDestination = destination;
                originalSource = source;
            }
            try {
                byte[] token = new byte[VariableLengthInteger.parseInt(header)];
                header.get(token);
                if (corruptedRetry && validRetry == null) {
                    assertArrayEquals(originalDestination, destination);
                    assertArrayEquals(originalSource, source);
                    assertEquals(0, token.length);
                    repeatedOriginal = true;
                }
                if (validRetry != null && Arrays.equals(destination, validRetry.getSourceConnectionId())) {
                    assertArrayEquals(validRetry.getRetryToken(), token);
                    usedRetryToken = true;
                }
            } catch (InvalidIntegerEncodingException | IntegerTooLargeException failure) {
                throw new IOException("Cannot read the Initial token", failure);
            }
        }

        private RetryPacket readRetry(DatagramPacket datagram) throws IOException {
            var issued = new RetryPacket(version);
            try {
                var bytes = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength()).slice();
                issued.parse(bytes, null, 0, new NullLogger(), 0);
                assertTrue(issued.validateIntegrityTag(originalDestination));
                return issued;
            } catch (Exception failure) {
                throw new IOException("Cannot read the peer Retry", failure);
            }
        }
    }

    private static final class LateInitialCloseSocket extends KwikDeferredDatagramSocket {
        final         CompletableFuture<Void> injected = new CompletableFuture<>();
        private final Version                 version;
        private final boolean                 netaServer;
        private       byte[]                  originalDestination;

        LateInitialCloseSocket(Version version, boolean netaServer) throws IOException {
            super(true);
            this.version = version;
            this.netaServer = netaServer;
        }

        @Override
        public void forward(DatagramPacket datagram) throws IOException {
            super.forward(datagram);
            if (netaServer && datagram != null)
                inspectClientDatagram(datagram);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            super.receive(datagram);
            if (!netaServer)
                inspectClientDatagram(datagram);
        }

        private void inspectClientDatagram(DatagramPacket datagram) throws IOException {
            if (injected.isDone())
                return;
            if (originalDestination == null) {
                var initial = findLevel(datagram, version, HandshakeDatagram.INITIAL);
                if (initial != null)
                    originalDestination = readConnectionId(initial);
            }
            var handshake = findLevel(datagram, version, HandshakeDatagram.HANDSHAKE);
            if (handshake == null)
                return;
            byte[] destination = readConnectionId(handshake);
            byte[] source = readConnectionId(handshake);
            var sender = netaServer ? Role.Client : Role.Server;
            try {
                var keys = new ConnectionSecrets(new VersionHolder(version), sender, null, new NullLogger());
                keys.computeInitialKeys(originalDestination);
                var packet = new InitialPacket(version, netaServer ? source : destination, netaServer ? destination : source, null, new ConnectionCloseFrame(version, 1, true));
                packet.setPacketNumber(1000);
                if (netaServer)
                    packet.ensureSize(1200);
                byte[] bytes = packet.generatePacketBytes(keys.getOwnAead(EncryptionLevel.Initial));

                // Check the serialized packet, then send from the same UDP endpoint as the handshake.
                var parsed = new InitialPacket(version);
                parsed.parse(ByteBuffer.wrap(bytes.clone()), keys.getOwnAead(EncryptionLevel.Initial), 999, new NullLogger(), 0);
                assertEquals(1000, parsed.getPacketNumber());
                var close = parsed.getFrames().stream().filter(ConnectionCloseFrame.class::isInstance).map(ConnectionCloseFrame.class::cast).findFirst().orElseThrow();
                assertTrue(close.hasTransportError());
                assertEquals(1, close.getErrorCode());
                super.forward(new DatagramPacket(bytes, bytes.length, datagram.getSocketAddress()));
                injected.complete(null);
            } catch (Exception failure) {
                injected.completeExceptionally(failure);
                throw new IOException("Could not send the protected late Initial close", failure);
            }
        }

        private static byte[] readConnectionId(ByteBuffer header) {
            var cid = new byte[Byte.toUnsignedInt(header.get())];
            header.get(cid);
            return cid;
        }
    }

    private static final class InitialDiscardSocket extends KwikDeferredDatagramSocket {
        private final Version       version;
        private final int           dropLimit;
        final         AtomicInteger dropped = new AtomicInteger();
        volatile      boolean       sawHandshake;
        volatile      boolean       sawLateInitial;

        InitialDiscardSocket(Version version, int dropLimit) throws IOException {
            super(true);
            this.version = version;
            this.dropLimit = dropLimit;
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            for (; ; ) {
                datagram.setLength(capacity);
                super.receive(datagram);
                boolean initial = containsLevel(datagram, version, HandshakeDatagram.INITIAL);
                boolean handshake = containsLevel(datagram, version, HandshakeDatagram.HANDSHAKE);
                if (initial && sawHandshake)
                    sawLateInitial = true;
                if (!handshake)
                    return;
                sawHandshake = true;
                if (dropped.get() == dropLimit)
                    return;
                dropped.incrementAndGet();
            }
        }
    }

    private static final class HandshakeSocket extends DatagramSocket {
        private final Version            version;
        private final HandshakeDatagram  target;
        private final int                drops;
        private final AmplificationAudit audit;
        private final AtomicInteger      matched = new AtomicInteger();

        HandshakeSocket(QuicConnection.QuicVersion version, HandshakeDatagram target, int drops) throws SocketException {
            this(version, target, drops, null);
        }

        HandshakeSocket(QuicConnection.QuicVersion version, HandshakeDatagram target, int drops, AmplificationAudit audit) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.version = wireVersion(version);
            this.target = target;
            this.drops = drops;
            this.audit = audit;
        }

        @Override
        public void send(DatagramPacket datagram) throws IOException {
            if (audit != null) {
                audit.sent(datagram.getLength(), containsLevel(datagram, version, HandshakeDatagram.HANDSHAKE));
            }
            super.send(datagram);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            while (true) {
                super.receive(datagram);
                if (audit != null) {
                    audit.received(datagram.getLength());
                }
                if (matched.get() > drops || !containsLevel(datagram, version, target)) {
                    return;
                }
                if (matched.incrementAndGet() > drops) {
                    if (drops == 0) {
                        try {
                            Thread.sleep(250);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException("Interrupted while delaying the first handshake flight", e);
                        }
                    }
                    return;
                }
                datagram.setLength(capacity);
            }
        }

    }

    private static boolean containsLevel(DatagramPacket datagram, Version version, HandshakeDatagram level) throws IOException {
        return findLevel(datagram, version, level) != null;
    }

    private static ByteBuffer findLevel(DatagramPacket datagram, Version version, HandshakeDatagram level) throws IOException {
        var packets = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength());
        try {
            while (packets.remaining() >= 7) {
                byte flags = packets.get();
                if (!LongHeaderPacket.isLongHeaderPacket(flags, version) || packets.getInt() != version.getId()) {
                    return null;
                }
                Class<?> type = LongHeaderPacket.determineType(flags, version);
                if (type == level.packetType) {
                    return packets;
                }
                if (type == RetryPacket.class) {
                    return null;
                }
                skipConnectionIds(packets);
                if (type == InitialPacket.class) {
                    skip(packets, VariableLengthInteger.parseInt(packets));
                }
                skip(packets, VariableLengthInteger.parseInt(packets));
            }
            return null;
        } catch (InvalidIntegerEncodingException | IntegerTooLargeException | IllegalArgumentException | java.nio.BufferUnderflowException e) {
            throw new IOException("Cannot locate handshake packets in received datagram", e);
        }
    }

    private static void skipConnectionIds(ByteBuffer packet) {
        skip(packet, Byte.toUnsignedInt(packet.get()));
        skip(packet, Byte.toUnsignedInt(packet.get()));
    }

    private static void skip(ByteBuffer packet, int length) {
        packet.position(packet.position() + length);
    }

    private static final class AmplificationAudit {
        private long    sent;
        private long    received;
        private long    excess;
        private boolean sentHandshake;

        synchronized void sent(int bytes, boolean handshake) {
            sent += bytes;
            sentHandshake |= handshake;
        }

        synchronized void received(int bytes) {
            if (!sentHandshake) {
                received += bytes;
                excess = Math.max(excess, received - 3 * sent);
            }
        }

        synchronized void verify() {
            assertTrue(received >= 1200, "expected a pre-validation server response");
            assertTrue(sentHandshake, "expected Kwik to respond at Handshake level");
            assertEquals(0, excess, "server exceeded three times the client's UDP bytes");
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void rejectsUnverifiedKwikServer(QuicConnection.QuicVersion version, boolean wrongIdentity) throws Exception {
        var manager = new NetManager();
        var handshakeClose = new CompletableFuture<Long>();
        var trace = new NullLogger() {
            @Override
            public void received(Instant time, int datagram, QuicPacket packet) {
                if (packet instanceof HandshakePacket) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof ConnectionCloseFrame close && close.hasTransportError()) {
                            handshakeClose.complete(close.getErrorCode());
                        }
                    }
                }
            }
        };
        // Keep Retry enabled without letting a wall-clock step expire the token before TLS verification.
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = serverWithRetryClock(socket, version, trace)) {
            server.registerApplicationProtocol(ALPN, (protocol, connection) -> new ApplicationProtocolConnection() {
            });
            server.start();
            var config = config(version, false);
            if (wrongIdentity) {
                config.getSslConfig().setPeerHost("wrong.example");
            } else {
                config.getSslConfig().setTrustManagers(null);
            }
            var initialized = new AtomicBoolean();
            var attempt = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), config);
            var failure = assertThrows(ExecutionException.class, () -> attempt.get(6, TimeUnit.SECONDS));
            assertInstanceOf(CertificateException.class, failure.getCause());
            assertEquals(0x12aL, handshakeClose.get(3, TimeUnit.SECONDS));
            assertFalse(initialized.get());
        } finally {
            manager.shutdown();
        }
    }
}
