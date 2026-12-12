/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.net.ssl.TrustManagerFactory;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.agent15.TlsConstants.NamedGroup;
import tech.kwik.agent15.extension.KeyShareExtension;
import tech.kwik.agent15.extension.ServerNameExtension;
import tech.kwik.agent15.handshake.ClientHello;
import tech.kwik.agent15.handshake.HelloRetryRequest;
import tech.kwik.agent15.handshake.ServerHello;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static net.hasor.neta.channel.transport.quic.real.handshake.KwikTlsCertificates.idnCertificate;
import static net.hasor.neta.channel.transport.quic.real.handshake.KwikTlsExchange.*;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikClientHelloInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,dns", "V2,dns", "V1,ip", "V2,ip", "V1,idn", "V2,idn", "V1,numericPeer", "V2,numericPeer", "V1,split", "V2,split" })
    void clientHelloUsesSharedNameRulesAndEmptySessionId(QuicVersion version, String mode) throws Exception {
        var trace = new InitialHelloTrace();
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false);
        var serverTls = QuicTlsTestSupport.serverConfig();
        String expected = switch (mode) {
            case "idn" -> "xn--bcher-kva.example";
            case "dns" -> "localhost";
            case "split" -> "routing.example";
            default -> null;
        };
        settings.getSslConfig().setSniHostName(switch (mode) {
            case "idn" -> "bücher.example.";
            case "ip" -> "127.0.0.1";
            case "split" -> "routing.example";
            default -> null;
        });
        if ("split".equals(mode)) {
            settings.getSslConfig().setPeerHost("localhost");
        }
        if ("idn".equals(mode)) {
            settings.getSslConfig().setPeerHost("bücher.example.");
            serverTls.setCertChainDirect(new X509Certificate[] { idnCertificate });
            KeyStore roots = KeyStore.getInstance("PKCS12");
            roots.load(null, null);
            roots.setCertificateEntry("idn", idnCertificate);
            var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(roots);
            settings.getSslConfig().setTrustManagers(trust.getTrustManagers());
        }
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var peer = KwikEndpoints.serverBuilder(socket, version, trace, serverTls).build()) {
            peer.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
            });
            peer.start();
            String hostname = "numericPeer".equals(mode) || "split".equals(mode) ? null : "localhost";
            var address = InetAddress.getByAddress(hostname, new byte[] { 127, 0, 0, 1 });
            var channel = (QuicChannel) manager.connectAsync(new InetSocketAddress(address, socket.getLocalPort()), ctx -> {
            }, settings).get(5, TimeUnit.SECONDS);
            var hello = ClientHello.parse(trace.message.get(2, TimeUnit.SECONDS), null);
            assertEquals(0, hello.getSessionId().length);
            var names = hello.getExtensions().stream().filter(ServerNameExtension.class::isInstance).map(ServerNameExtension.class::cast).map(ServerNameExtension::getHostName).toList();
            assertEquals(expected == null ? List.of() : List.of(expected), names);
            assertEquals(expected, channel.getSslContext().getSniHostName());
            assertEquals(switch (mode) {
                case "numericPeer" -> "127.0.0.1";
                case "idn" -> "xn--bcher-kva.example";
                default -> "localhost";
            }, channel.getSslContext().getPeerHost());
            assertEquals(serverTls.getCertChainDirect()[0], channel.getSslContext().getPeerCertificates()[0]);
            channel.ping(2000).get(3, TimeUnit.SECONDS);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void clientAnswersHelloRetryRequestWithP256(QuicVersion version) throws Exception {
        var hellos = new ConcurrentSkipListMap<Long, byte[]>();
        var trace = new NullLogger() {
            @Override
            public void received(Instant time, int datagram, QuicPacket packet) {
                if (packet instanceof InitialPacket) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof CryptoFrame crypto)
                            hellos.putIfAbsent(crypto.getOffset(), crypto.getStreamData());
                    }
                }
            }
        };
        var manager = new NetManager();
        var kwikBytes = new CompletableFuture<byte[]>();
        var echoed = new CompletableFuture<byte[]>();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikEndpoints.serverBuilder(socket, version, trace).withSupportedGroups(List.of(NamedGroup.secp256r1)).build()) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> echoInKwik(kwikBytes));
            server.start();
            var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> readSingleStream((QuicChannel) ctx.getChannel(), (stream, bytes) -> echoed.complete(bytes)), KwikEndpoints.config(version, false)).get(5, TimeUnit.SECONDS);
            assertRetriedClientShares(hellos, NamedGroup.x25519);
            channel.sendData(QuicMessage.of(channel.allocateBidiStreamId(), ByteBuf.wrap(ECHO), true)).get(3, TimeUnit.SECONDS);
            assertArrayEquals(ECHO, kwikBytes.get(3, TimeUnit.SECONDS));
            assertArrayEquals(ECHO, echoed.get(3, TimeUnit.SECONDS));
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,already-sent,303", "V2,already-sent,303", "V1,unsupported,303", "V2,unsupported,303", "V1,truncated,306", "V2,truncated,306", "V1,unchanged,303", "V2,unchanged,303" })
    void clientChecksHelloRetryRequestShareOnWire(QuicVersion version, String selection, long expected) throws Exception {
        var manager = new NetManager();
        var initialized = new AtomicBoolean();
        var trace = new CloseCodeTrace();
        var retryRandom = java.util.HexFormat.of().parseHex("cf21ad74e59a6111be1d8c021e65b891c2a211167abb8c5e079e09e2c8a8339c");
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            var server = KwikTransportPeer.openWithServerHello(socket, version, extensions -> {
                extensions.removeIf(ext -> ext.getType() == 51);
                if (!"unchanged".equals(selection)) {
                    byte[] group = switch (selection) {
                        case "already-sent" -> new byte[] { 0, 29 };
                        case "unsupported" -> new byte[] { 0, 24 };
                        case "truncated" -> new byte[] { 0 };
                        default -> throw new IllegalArgumentException(selection);
                    };
                    extensions.add(KwikTransportPeer.wireExtension(51, group));
                }
            }, wire -> System.arraycopy(retryRandom, 0, wire, 6, retryRandom.length), trace);
            try {
                server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                });
                server.start();
                var attempt = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), KwikEndpoints.config(version, false));
                var failure = assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
                assertInstanceOf(javax.net.ssl.SSLHandshakeException.class, failure.getCause());
                assertEquals(expected, trace.code.get(3, TimeUnit.SECONDS));
                assertFalse(initialized.get());
            } finally {
                KwikEndpoints.closeTestServer(server);
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,true", "V2,true,true", "V1,false,true", "V2,false,true", "V1,true,false", "V2,true,false", "V1,false,false", "V2,false,false" })
    void obsoleteHelloRaisesProtocolVersion(QuicVersion version, boolean netaServer, boolean tls12) throws Exception {
        var manager = new NetManager();
        var trace = new CloseCodeTrace();
        var initialized = new AtomicBoolean();
        try {
            var config = KwikEndpoints.config(version, netaServer);
            if (netaServer) {
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> initialized.set(true), config);
                var peer = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).build();
                try {
                    KwikTransportPeer.configureClientHello(peer, extensions -> {
                        if (tls12)
                            extensions.replaceAll(ext -> ext.getType() == 43 ? KwikTransportPeer.wireExtension(43, new byte[] { 2, 3, 3 }) : ext);
                    }, wire -> setObsoleteHelloVersion(wire, true, tls12));
                    assertThrows(IOException.class, peer::connect);
                    assertEquals(0x146L, trace.code.get(3, TimeUnit.SECONDS));
                } finally {
                    peer.close();
                }
            } else {
                try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
                    var server = KwikTransportPeer.openWithServerHello(socket, version, extensions -> {
                        if (tls12)
                            extensions.removeIf(ext -> ext.getType() == 43 || ext.getType() == 51);
                    }, wire -> setObsoleteHelloVersion(wire, false, tls12), trace);
                    try {
                        server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                        });
                        server.start();
                        var attempt = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), config);
                        var failure = assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
                        assertInstanceOf(javax.net.ssl.SSLHandshakeException.class, failure.getCause());
                        assertEquals(0x146L, trace.code.get(3, TimeUnit.SECONDS));
                    } finally {
                        KwikEndpoints.closeTestServer(server);
                    }
                }
            }
            assertFalse(initialized.get());
        } finally {
            manager.shutdown();
        }
    }

    private static void setObsoleteHelloVersion(byte[] wire, boolean clientHello, boolean tls12) {
        var hello = ByteBuffer.wrap(wire);
        if (tls12) {
            hello.position(39 + Byte.toUnsignedInt(wire[38]));
            if (clientHello)
                assertEquals(2, hello.getShort(), "Expected one offered cipher suite");
            hello.putShort((short) 0xc02f);
        } else {
            hello.putShort(4, (short) 0x0300);
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,subset", "V2,subset", "V1,reversed", "V2,reversed", "V1,unlisted", "V2,unlisted" })
    void offeredKeySharesFollowSupportedGroups(QuicVersion version, String order) throws Exception {
        var manager = new NetManager();
        var initialized = new AtomicBoolean();
        var trace = new CloseCodeTrace();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                initialized.set(true);
                echoInNeta().config(ctx);
            }, KwikEndpoints.config(version, true));
            var peer = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).preferredGroups(List.of(NamedGroup.x25519)).supportedGroups(List.of(NamedGroup.x25519)).build();
            try {
                KwikTransportPeer.configureClientHelloExtensions(peer, extensions -> {
                    var offered = extensions.stream().filter(KeyShareExtension.class::isInstance).map(KeyShareExtension.class::cast).findFirst().orElseThrow();
                    var entries = offered.getKeyShareEntries();
                    assertEquals(1, entries.size());
                    assertEquals(NamedGroup.x25519, entries.get(0).getNamedGroup());
                    byte[] key = entries.get(0).getKeyExchangeData();
                    var genuine = ByteBuffer.allocate(4 + key.length).putShort(NamedGroup.x25519.value).putShort((short) key.length).put(key).array();
                    byte[] unknown = { 0x7a, 0x7a, 0, 1, 'x' };
                    var shares = ByteBuffer.allocate(2 + genuine.length + unknown.length);
                    shares.putShort((short) (shares.capacity() - 2));
                    if ("reversed".equals(order))
                        shares.put(genuine).put(unknown);
                    else
                        shares.put(unknown).put(genuine);
                    byte[] groups = "unlisted".equals(order) ? new byte[] { 0, 4, 0x6a, 0x6a, 0, 29 } : new byte[] { 0, 6, 0x7a, 0x7a, 0x6a, 0x6a, 0, 29 };
                    extensions.replaceAll(ext -> switch (ext.getType()) {
                        case 10 -> KwikTransportPeer.wireExtension(10, groups);
                        case 51 -> KwikTransportPeer.wireExtension(51, shares.array());
                        default -> ext;
                    });
                });
                if ("subset".equals(order)) {
                    peer.connect();
                    var stream = peer.createStream(true);
                    stream.getOutputStream().write(ECHO);
                    stream.getOutputStream().close();
                    assertArrayEquals(ECHO, stream.getInputStream().readAllBytes());
                } else {
                    assertThrows(IOException.class, peer::connect);
                    assertEquals(0x12fL, trace.code.get(3, TimeUnit.SECONDS));
                    assertFalse(initialized.get());
                }
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,V1", "V2,V2", "V1,V2", "V2,V1" })
    void serverRequestsP256WhenClientOnlySentP384(QuicVersion initial, QuicVersion selected) throws Exception {
        var hellos = new ConcurrentSkipListMap<Long, byte[]>();
        var trace = new InitialHelloTrace() {
            @Override
            public void sent(Instant time, List<QuicPacket> packets) {
                for (var packet : packets) {
                    if (packet instanceof InitialPacket) {
                        for (var frame : packet.getFrames()) {
                            if (frame instanceof CryptoFrame crypto)
                                hellos.putIfAbsent(crypto.getOffset(), crypto.getStreamData());
                        }
                    }
                }
            }
        };
        var manager = new NetManager();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoInNeta(), KwikEndpoints.config(selected, true));
            var peer = KwikEndpoints.client(listener.getListenPort(), initial).logger(trace).preferredVersion(selected).preferredGroups(List.of(NamedGroup.secp384r1)).supportedGroups(List.of(NamedGroup.secp384r1, NamedGroup.secp256r1)).build();
            try {
                var offered = initial == selected ? List.of(Version.of(initial)) : List.of(Version.of(initial), Version.of(selected));
                KwikTransportPeer.configureClientTransportParameters(peer, initial, parameters -> parameters.setVersionInformation(new TransportParameters.VersionInformation(Version.of(initial), offered)));
                peer.connect();
                assertEquals(selected, peer.getQuicVersion());
                var response = trace.message.get(3, TimeUnit.SECONDS);
                var retry = assertInstanceOf(HelloRetryRequest.class, ServerHello.parse(response, response.remaining()));
                assertEquals(NamedGroup.secp256r1, retry.getSelectedGroup().orElseThrow());
                assertRetriedClientShares(hellos, NamedGroup.secp384r1);
                var stream = peer.createStream(true);
                stream.getOutputStream().write(ECHO);
                stream.getOutputStream().close();
                assertArrayEquals(ECHO, stream.getInputStream().readAllBytes());
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void assertRetriedClientShares(ConcurrentSkipListMap<Long, byte[]> hellos, NamedGroup firstGroup) throws Exception {
        byte[] first = hellos.get(0L);
        assertNotNull(first);
        assertEquals(List.of(0L, (long) first.length), List.copyOf(hellos.keySet()));
        for (var entry : hellos.entrySet()) {
            var hello = ClientHello.parse(ByteBuffer.wrap(entry.getValue()), null);
            var shares = hello.getExtensions().stream().filter(KeyShareExtension.class::isInstance).map(KeyShareExtension.class::cast).findFirst().orElseThrow().getKeyShareEntries();
            assertEquals(List.of(entry.getKey() == 0 ? firstGroup : NamedGroup.secp256r1), shares.stream().map(KeyShareExtension.KeyShareEntry::getNamedGroup).toList());
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void serverAcceptsP256KeyShare(QuicVersion version) throws Exception {
        var trace = new InitialHelloTrace();
        var manager = new NetManager();
        var connected = new CompletableFuture<QuicChannel>();
        try {
            var config = KwikEndpoints.config(version, true);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, config);
            KwikEndpoints.onConnection(listener, connected::complete);
            var peer = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).preferredGroups(List.of(NamedGroup.secp256r1)).supportedGroups(List.of(NamedGroup.secp256r1)).build();
            try {
                peer.connect();
                var wire = trace.message.get(2, TimeUnit.SECONDS);
                var hello = assertInstanceOf(ServerHello.class, ServerHello.parse(wire, wire.remaining()));
                var keyShare = hello.getExtensions().stream().filter(KeyShareExtension.class::isInstance).map(KeyShareExtension.class::cast).findFirst().orElseThrow();
                assertEquals(List.of(NamedGroup.secp256r1), keyShare.getKeyShareEntries().stream().map(KeyShareExtension.KeyShareEntry::getNamedGroup).toList());
                connected.get(5, TimeUnit.SECONDS).ping(2000).get(3, TimeUnit.SECONDS);
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }
}
