/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.ticket;
import java.io.IOException;
import java.math.BigInteger;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.security.auth.x500.X500Principal;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikInitialToken;
import net.hasor.neta.channel.transport.quic.real.QuicInteropErrorObserver;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.ssl.SslClientAuth;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.string.StringDuplex;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.agent15.TlsConstants.NamedGroup;
import tech.kwik.agent15.extension.*;
import tech.kwik.agent15.handshake.ClientHello;
import tech.kwik.agent15.handshake.HelloRetryRequest;
import tech.kwik.agent15.handshake.NewSessionTicketMessage;
import tech.kwik.agent15.handshake.ServerHello;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicSessionTicket;
import tech.kwik.core.QuicStream;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.impl.QuicSessionTicketImpl;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.RetryPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnectionConfig;
import tech.kwik.core.server.ServerConnector;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(22)
class QuicKwikTicketInteropTest {
    private static PrivateKey      alternateKey;
    private static X509Certificate alternateCertificate;

    @BeforeAll
    static void prepareAlternateIdentity() throws Exception {
        var generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        var keys = generator.generateKeyPair();
        var name = new X500Principal("CN=localhost");
        var cert = new JcaX509v3CertificateBuilder(name, BigInteger.TWO, Date.from(Instant.parse("2019-01-01T00:00:00Z")), Date.from(Instant.parse("2119-01-01T00:00:00Z")), name, keys.getPublic());
        cert.addExtension(Extension.subjectAlternativeName, false, new GeneralNames(new GeneralName[] { new GeneralName(GeneralName.dNSName, "localhost"), new GeneralName(GeneralName.dNSName, "other.example") }));
        var signer = new JcaContentSignerBuilder("SHA256withECDSA").build(keys.getPrivate());
        alternateCertificate = new JcaX509CertificateConverter().getCertificate(cert.build(signer));
        alternateKey = keys.getPrivate();
    }

    @ParameterizedTest
    @CsvSource({ "V1,changed-alpn", "V2,changed-alpn", "V1,rejected-alpn", "V2,rejected-alpn", "V1,changed-sni", "V2,changed-sni" })
    void rechecksServerNameAndAlpnBeforeAcceptingAnOfferedTicket(QuicVersion version, String change) throws Exception {
        boolean reject = change.equals("rejected-alpn");
        String alternate = "neta-quic-alt";
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
        settings.getSslConfig().setAppProtocol(new String[] { alternate, KwikEndpoints.ALPN });
        settings.getSslConfig().setSniHostName(null);
        settings.getSslConfig().setCertChainDirect(new X509Certificate[] { alternateCertificate });
        settings.getSslConfig().setPrivateKeyDirect(alternateKey);
        var selections = new AtomicInteger();
        if (reject)
            settings.getSslConfig().setAppProtocolSelector((channel, offered) -> selections.incrementAndGet() == 2 ? null : offered.get(0));
        var accepted = new java.util.concurrent.LinkedBlockingQueue<QuicChannel>();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoPipeline(), settings);
            KwikEndpoints.onConnection(listener, accepted::add);
            QuicSessionTicket ticket = null;
            for (int i = 0; i < 2; i++) {
                var trace = new TlsTrace();
                String protocol = i == 1 && change.equals("changed-alpn") ? alternate : KwikEndpoints.ALPN;
                var builder = KwikEndpoints.client(listener.getListenPort(), version, alternateCertificate).applicationProtocol(protocol).logger(trace);
                if (i == 1)
                    builder.sessionTicket(ticket);
                boolean changedName = i == 1 && change.equals("changed-sni");
                var peer = builder.build();
                try {
                    if (changedName)
                        KwikTransportPeer.useServerName(peer, "other.example");
                    if (i == 1 && reject) {
                        assertThrows(java.net.ConnectException.class, peer::connect);
                        assertTrue(trace.offeredTicket.get(3, TimeUnit.SECONDS));
                        assertEquals(0x178, trace.closeCode.get(3, TimeUnit.SECONDS));
                        assertEquals(2, selections.get());
                        assertTrue(accepted.isEmpty());
                        return;
                    }
                    peer.connect();
                    assertEquals(i == 1, trace.offeredTicket.get(3, TimeUnit.SECONDS));
                    assertEquals(changedName ? "other.example" : "localhost", trace.serverName.get(3, TimeUnit.SECONDS));
                    assertFalse(peer.getServerCertificateChain().isEmpty());
                    var connection = accepted.poll(3, TimeUnit.SECONDS);
                    assertNotNull(connection);
                    assertEquals(protocol, connection.getSslContext().getApplicationProtocol());
                    assertEcho(peer, "resumption-check");
                    if (i == 0)
                        ticket = KwikTicketExchange.awaitTicket(peer);
                } finally {
                    peer.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    void changedServerIdentityOrPolicyRejectsOldTicket(QuicVersion version, boolean changePolicy) throws Exception {
        var original = QuicTlsTestSupport.serverConfig();
        var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
        var ssl = new SslConfig();
        ssl.setAppProtocol(original.getAppProtocol());
        ssl.setSniHostName("localhost");
        ssl.setCertChainDirect(original.getCertChainDirect());
        ssl.setPrivateKeyDirect(original.getPrivateKeyDirect());
        ssl.setTrustManagers(QuicTlsTestSupport.clientConfig().getTrustManagers());
        ssl.setClientAuth(SslClientAuth.NONE);
        settings.setSslConfig(ssl);
        var trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("first", original.getCertChainDirect()[0]);
        trust.setCertificateEntry("second", alternateCertificate);

        var echo = echoPipeline();
        var manager = new NetManager();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echo, settings);
            int port = listener.getListenPort();
            var firstTrace = new TlsTrace();
            var first = KwikEndpoints.client(port, version).customTrustStore(trust).logger(firstTrace).build();
            QuicSessionTicket ticket;
            try {
                first.connect();
                assertEquals(original.getCertChainDirect()[0], first.getServerCertificateChain().get(0));
                assertFalse(firstTrace.offeredTicket.get(3, TimeUnit.SECONDS));
                assertFalse(firstTrace.requestedClientCertificate.isDone());
                assertEcho(first, "before-change");
                ticket = KwikTicketExchange.awaitTicket(first);
            } finally {
                first.close();
            }
            if (changePolicy) {
                ssl.setClientAuth(SslClientAuth.OPTIONAL);
            } else {
                listener.close().get(5, TimeUnit.SECONDS);
                var changed = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
                changed.getSslConfig().setCertChainDirect(new X509Certificate[] { alternateCertificate });
                changed.getSslConfig().setPrivateKeyDirect(alternateKey);
                manager.bind(new InetSocketAddress("127.0.0.1", port), echo, changed);
            }
            var nextTrace = new TlsTrace();
            var next = KwikEndpoints.client(port, version).customTrustStore(trust).logger(nextTrace).sessionTicket(ticket).build();
            try {
                next.connect();
                assertTrue(nextTrace.offeredTicket.get(3, TimeUnit.SECONDS));
                assertEquals(changePolicy ? original.getCertChainDirect()[0] : alternateCertificate, next.getServerCertificateChain().get(0));
                assertEquals(changePolicy, nextTrace.requestedClientCertificate.isDone());
                assertEcho(next, "after-change");
            } finally {
                next.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false,false", "V2,false,false", "V1,true,false", "V2,true,false", "V1,false,true", "V2,false,true", "V1,true,true", "V2,true,true" })
    void resumesOrFallsBackWithUnknownIdentity(QuicVersion version, boolean unknown, boolean retry) throws Exception {
        checkServerTicketSelection(version, unknown, retry, false);
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void serverResumesWithoutEarlyDataWhenTicketAgeIsSkewed(QuicVersion version) throws Exception {
        checkServerTicketSelection(version, false, false, true);
    }

    private void checkServerTicketSelection(QuicVersion version, boolean unknown, boolean retry, boolean skewAge) throws Exception {
        var manager = new NetManager();
        try {
            var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoPipeline(), settings);
            QuicSessionTicket ticket = null;
            long issuedAgeAdd = 0;
            long issuedAt = System.nanoTime();
            long twoDays = TimeUnit.DAYS.toMillis(2);
            for (int attempt = 0; attempt < 2; attempt++) {
                var trace = new TlsTrace();
                var builder = KwikEndpoints.client(listener.getListenPort(), version).logger(trace);
                if (ticket != null) {
                    builder.sessionTicket(ticket);
                }
                boolean attemptsEarlyData = skewAge && attempt == 1;
                if (attemptsEarlyData) {
                    // Kwik resets the send buffer for 1-RTT replay on rejection. Deliver the server
                    // flight only after the sender has actually sent the 0-RTT STREAM under test.
                    builder.socketFactory(destination -> new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)) {
                        @Override
                        public void receive(DatagramPacket datagram) throws IOException {
                            super.receive(datagram);
                            if (!trace.earlyStream.isDone()) {
                                try {
                                    trace.earlyStream.get(3, TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new IOException(e);
                                } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
                                    throw new IOException("Kwik did not send a 0-RTT STREAM before handshake completion", e);
                                }
                            }
                        }
                    });
                } else if (retry) {
                    var token = new KwikInitialToken(Version.of(version), "foreign-token".getBytes(US_ASCII));
                    builder.socketFactory(destination -> new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)) {
                        @Override
                        public void send(DatagramPacket datagram) throws IOException {
                            super.send(token.apply(datagram));
                        }
                    });
                }
                var peer = builder.build();
                try {
                    if (attemptsEarlyData) {
                        byte[] request = "skewed-ticket-early-data\n".getBytes(US_ASCII);
                        var streams = peer.connect(List.of(new QuicClientConnection.StreamEarlyData(request, false)));
                        assertArrayEquals(request, trace.earlyStream.get(3, TimeUnit.SECONDS));
                        assertNotEquals(QuicClientConnectionImpl.EarlyDataStatus.Accepted, ((QuicClientConnectionImpl) peer).getEarlyDataStatus());
                        assertArrayEquals(request, streams.get(0).getInputStream().readNBytes(request.length));
                    } else {
                        peer.connect();
                        assertEquals(QuicClientConnectionImpl.EarlyDataStatus.None, ((QuicClientConnectionImpl) peer).getEarlyDataStatus());
                    }
                    assertEquals(attemptsEarlyData, trace.hello.get(3, TimeUnit.SECONDS).getExtensions().stream().anyMatch(EarlyDataExtension.class::isInstance));
                    assertEquals(attempt != 0, trace.offeredTicket.get(3, TimeUnit.SECONDS));
                    assertEquals(retry ? 1 : 0, trace.retries.get());
                    assertEquals(attempt != 0 && !unknown, peer.getServerCertificateChain().isEmpty());
                    assertEcho(peer, "resumption-check");
                    assertEquals(Set.of(EncryptionLevel.Initial, EncryptionLevel.Handshake, EncryptionLevel.App), trace.receivedLevels);
                    if (attemptsEarlyData) {
                        long age = (trace.obfuscatedAge.get(3, TimeUnit.SECONDS) - issuedAgeAdd) & 0xffffffffL;
                        assertTrue(age >= twoDays && age <= twoDays + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - issuedAt) + 1000);
                    }
                    if (attempt == 0) {
                        ticket = KwikTicketExchange.awaitTicket(peer);
                        assertEquals(86_400, ticket.getTlsSessionTicket().getTicketLifeTime());
                        assertEquals(0xffffffffL, ticket.getTlsSessionTicket().getEarlyDataMaxSize());
                        if (skewAge) {
                            issuedAgeAdd = ticket.getTlsSessionTicket().getTicketAgeAdd();
                            ticket = withReportedAgeOffset(ticket, twoDays);
                        }
                        if (unknown) {
                            ticket = QuicSessionTicketImpl.deserialize(ticket.serialize());
                            new SecureRandom().nextBytes(ticket.getTlsSessionTicket().getTicket());
                        }
                    }
                } finally {
                    peer.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static QuicSessionTicket withReportedAgeOffset(QuicSessionTicket ticket, long millis) {
        byte[] serialized = ticket.serialize();
        try {
            // Kwik serializes a length-prefixed Agent15 ticket, which starts with two longs.
            var fields = ByteBuffer.wrap(serialized);
            int tlsLength = fields.getInt();
            assertTrue(tlsLength >= 2 * Long.BYTES && tlsLength <= fields.remaining());
            assertEquals(ticket.getTlsSessionTicket().getTicketCreationDate().getTime(), fields.getLong());
            long ageAdd = fields.getLong();
            assertEquals(ticket.getTlsSessionTicket().getTicketAgeAdd(), ageAdd);
            fields.putLong(Integer.BYTES + Long.BYTES, (ageAdd + millis) & 0xffffffffL);
            return QuicSessionTicketImpl.deserialize(serialized);
        } finally {
            Arrays.fill(serialized, (byte) 0);
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false,false", "V2,false,false", "V1,true,false", "V2,true,false", "V1,false,true", "V2,false,true", "V1,true,true", "V2,true,true" })
    void clientResumesOrFallsBackWhenThePeerLosesItsTickets(QuicVersion version, boolean forgetTicket, boolean retry) throws Exception {
        checkClientTicketSelection(version, forgetTicket, retry, false);
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void clientResumesAfterSkippingNewestTicketWithoutPeerIdentity(QuicVersion version) throws Exception {
        checkClientTicketSelection(version, false, false, true);
    }

    private void checkClientTicketSelection(QuicVersion version, boolean forgetTicket, boolean retry, boolean invalidNewest) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false).setStreamMode(QuicChannelMode.STREAM);
        ServerConnector server = null;
        try {
            var trace = new KwikServerTicketTrace();
            var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
            var address = (InetSocketAddress) socket.getLocalSocketAddress();
            server = ticketServer(socket, version, trace, retry);
            exchangeWithKwik(manager, address, settings);
            trace.verify(false, false, retry);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            while (QuicTlsTestSupport.clientTicketCount(settings, address.getPort()) == 0 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertTrue(QuicTlsTestSupport.clientTicketCount(settings, address.getPort()) > 0);
            assertEquals(0xffffffffL, trace.ticket.get(3, TimeUnit.SECONDS).getEarlyDataExtension().getMaxEarlyDataSize());

            var issuedLabel = trace.ticket.get().getTicket();
            if (invalidNewest)
                QuicTlsTestSupport.addClientTicketWithoutPeerIdentity(settings, address.getPort());
            if (forgetTicket) {
                KwikEndpoints.closeTestServer(server);
                trace = new KwikServerTicketTrace();
                server = ticketServer(new DatagramSocket(address), version, trace, retry);
            } else {
                trace.reset();
            }
            exchangeWithKwik(manager, address, settings);
            trace.verify(true, !forgetTicket, retry);
            if (invalidNewest) {
                var offered = trace.firstClientHello().getExtensions().stream().filter(ClientHelloPreSharedKeyExtension.class::isInstance).map(ClientHelloPreSharedKeyExtension.class::cast).findFirst().orElseThrow();
                assertEquals(1, offered.getIdentities().size());
                assertArrayEquals(issuedLabel, offered.getIdentities().get(0).getIdentity());
            }
        } finally {
            manager.shutdown();
            if (server != null) {
                KwikEndpoints.closeTestServer(server);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void disabledEarlyDatagramUsesConnectionSendError(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false).setDisableDatagram(true).setEarlyData(QuicEarlyData.datagram(new byte[] { 1 }));
        var failure = new CompletableFuture<Throwable>();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var peer = ticketServer(socket, version, new KwikServerTicketTrace(), false)) {
            var address = (InetSocketAddress) socket.getLocalSocketAddress();
            var channel = (QuicChannel) manager.connectAsync(address, ctx -> {
                ctx.addLastEncoder(QuicInteropErrorObserver.observeQuicError(net.hasor.neta.channel.SoSndException.class, (context, error) -> failure.complete(error)));
            }, settings).get(5, TimeUnit.SECONDS);
            assertInstanceOf(IllegalStateException.class, failure.get(3, TimeUnit.SECONDS).getCause());
            channel.ping(2000).get(3, TimeUnit.SECONDS);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void clientSendsEarlyStreamAndContinuesOnSameSubchannel(QuicVersion version, boolean accept) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false).setStreamMode(QuicChannelMode.STREAM);
        var trace = new KwikServerTicketTrace();
        ServerConnector server = null;
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            server = ticketServer(socket, version, trace, false);
            var address = (InetSocketAddress) socket.getLocalSocketAddress();
            exchangeWithKwik(manager, address, settings);
            trace.awaitIssuedTicketAck();
            assertTrue(QuicTlsTestSupport.clientTicketCount(settings, address.getPort()) > 0);
            trace.reset();
            if (!accept) {
                KwikEndpoints.closeTestServer(server);
                server = ticketServer(new DatagramSocket(address), version, trace, false);
            }
            settings.setEarlyData(net.hasor.neta.channel.transport.quic.QuicEarlyData.bidirectional("resumption-".getBytes(US_ASCII)));
            var streamId = new CompletableFuture<Long>();
            var received = new CompletableFuture<String>();
            var connection = (QuicChannel) manager.connectAsync(address, ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                    ctx.addLast(new net.hasor.neta.codec.QuicMessageByteBufDuplex());
                    ctx.addLastDecoder(new LineBasedFrameHandler());
                    ctx.addLast(new StringDuplex());
                    stream.subscribe(event -> {
                        if (event.getData() instanceof String value) {
                            received.complete(value);
                        }
                    });
                    streamId.complete(stream.getChannelId());
                }
            }, settings).get(5, TimeUnit.SECONDS);
            var stream = (QuicStreamChannel) manager.findChannel(streamId.get(3, TimeUnit.SECONDS));
            assertSame(connection, stream.getParent());
            stream.sendData("check\n").get(3, TimeUnit.SECONDS);
            assertEquals("resumption-check", received.get(4, TimeUnit.SECONDS));
            assertEquals(accept, trace.acceptedEarly.get(3, TimeUnit.SECONDS));
            if (accept) {
                assertTrue(trace.received.contains(EncryptionLevel.ZeroRTT), trace::echoHistory);
            }
        } finally {
            manager.shutdown();
            if (server != null) {
                KwikEndpoints.closeTestServer(server);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void resumedPskDoesNotAuthorizeUnrequestedEarlyData(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false).setStreamMode(QuicChannelMode.STREAM);
        var acceptEarly = new java.util.concurrent.atomic.AtomicBoolean();
        var trace = new KwikServerTicketTrace();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikTransportPeer.openWithServerTls(socket, version, engine -> {
            if (acceptEarly.get())
                engine.addServerExtensions(new EarlyDataExtension());
        }, trace)) {
            installTicketEcho(server, trace.echoFailure);
            server.start();
            var address = (InetSocketAddress) socket.getLocalSocketAddress();
            exchangeWithKwik(manager, address, settings);
            trace.verify(false, false, false);
            trace.awaitIssuedTicketAck();
            assertTrue(QuicTlsTestSupport.clientTicketCount(settings, address.getPort()) > 0);

            trace.reset();
            acceptEarly.set(true);
            var attempt = manager.connectAsync(address, ctx -> fail("application opened after unsolicited early_data"), settings);
            var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
            assertInstanceOf(javax.net.ssl.SSLHandshakeException.class, failure.getCause());
            assertEquals(0x16eL, trace.transportError.get(4, TimeUnit.SECONDS));
            trace.verifyHello(true, true, false);
            assertTrue(trace.acceptedEarly.get(3, TimeUnit.SECONDS));
            assertEquals(0, QuicTlsTestSupport.clientTicketCount(settings, address.getPort()));

            trace.reset();
            acceptEarly.set(false);
            exchangeWithKwik(manager, address, settings);
            trace.verify(false, false, false);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void clientRejectsInvalidPskSelection(QuicVersion version, boolean replaceIndex) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false).setStreamMode(QuicChannelMode.STREAM);
        var trace = new KwikServerTicketTrace();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikTransportPeer.openWithServerHelloExtensions(socket, version, extensions -> {
            for (var item : List.copyOf(extensions)) {
                if (item instanceof ServerPreSharedKeyExtension selected) {
                    assertEquals(0, selected.getSelectedIdentity());
                    if (replaceIndex) {
                        extensions.set(extensions.indexOf(item), new ServerPreSharedKeyExtension(1));
                    } else {
                        assertTrue(extensions.removeIf(tech.kwik.agent15.extension.KeyShareExtension.class::isInstance));
                    }
                }
            }
        }, trace)) {
            installTicketEcho(server, trace.echoFailure);
            server.start();
            var address = (InetSocketAddress) socket.getLocalSocketAddress();
            exchangeWithKwik(manager, address, settings);
            trace.verify(false, false, false);
            trace.awaitIssuedTicketAck();
            trace.reset();

            var attempt = manager.connectAsync(address, ctx -> fail("invalid PSK selection reached the application"), settings);
            var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
            assertInstanceOf(javax.net.ssl.SSLHandshakeException.class, failure.getCause());
            assertEquals(0x12fL, trace.transportError.get(4, TimeUnit.SECONDS));
            var offered = trace.firstClientHello().getExtensions().stream().filter(ClientHelloPreSharedKeyExtension.class::isInstance).map(ClientHelloPreSharedKeyExtension.class::cast).findFirst().orElseThrow();
            assertEquals(1, offered.getIdentities().size());
            var hello = trace.serverHello.get(3, TimeUnit.SECONDS);
            var selected = hello.getExtensions().stream().filter(ServerPreSharedKeyExtension.class::isInstance).map(ServerPreSharedKeyExtension.class::cast).findFirst().orElseThrow();
            assertEquals(replaceIndex ? 1 : 0, selected.getSelectedIdentity());
            assertEquals(replaceIndex, hello.getExtensions().stream().anyMatch(tech.kwik.agent15.extension.KeyShareExtension.class::isInstance));
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void foreignPskOfferRequiresKeyExchangeModes(QuicVersion version) throws Exception {
        var manager = new NetManager();
        try {
            var loopback = new InetSocketAddress("127.0.0.1", 0);
            var issuer = manager.bind(loopback, echoPipeline(), KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM));
            var client = KwikEndpoints.client(issuer.getListenPort(), version).build();
            QuicSessionTicket ticket;
            try {
                client.connect();
                assertEcho(client, "issuer");
                ticket = KwikTicketExchange.awaitTicket(client);
            } finally {
                client.close();
            }

            var accepted = new AtomicInteger();
            var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
            var listener = manager.bind(loopback, echoPipeline(), settings);
            KwikEndpoints.onConnection(listener, channel -> accepted.incrementAndGet());
            for (boolean omitModes : new boolean[] { true, false }) {
                var trace = new TlsTrace();
                var peer = KwikEndpoints.client(listener.getListenPort(), version).sessionTicket(ticket).logger(trace).build();
                try {
                    if (omitModes) {
                        KwikTransportPeer.offerPskModes(peer);
                        assertThrows(IOException.class, peer::connect);
                        assertEquals(0x16dL, trace.closeCode.get(4, TimeUnit.SECONDS));
                        assertEquals(0, accepted.get());
                    } else {
                        peer.connect();
                        assertFalse(peer.getServerCertificateChain().isEmpty());
                        assertEcho(peer, "full-handshake");
                        assertEquals(1, accepted.get());
                    }
                    assertTrue(trace.offeredTicket.get(3, TimeUnit.SECONDS));
                    var extensions = trace.hello.get(3, TimeUnit.SECONDS).getExtensions();
                    assertEquals(!omitModes, extensions.stream().anyMatch(extension -> extension.getType() == 45));
                } finally {
                    peer.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void incompatiblePskModesPreserveOriginalTicket(QuicVersion version, boolean omitModes) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoPipeline(), settings);
            QuicSessionTicket ticket = null;
            for (int attempt = 0; attempt < 3; attempt++) {
                var trace = new TlsTrace();
                var builder = KwikEndpoints.client(listener.getListenPort(), version).logger(trace);
                boolean offerTicket = attempt == 2 || attempt == 1 && !omitModes;
                if (offerTicket)
                    builder.sessionTicket(ticket);
                var peer = builder.build();
                try {
                    if (attempt == 1) {
                        KwikTransportPeer.offerPskModes(peer, omitModes ? new byte[0] : new byte[] { 0, 126 });
                    } else if (attempt == 2) {
                        KwikTransportPeer.offerPskModes(peer, (byte) 126, (byte) 1);
                    }
                    peer.connect();
                    assertEquals(offerTicket, trace.offeredTicket.get(3, TimeUnit.SECONDS));
                    assertEquals(attempt == 2, peer.getServerCertificateChain().isEmpty());
                    assertEcho(peer, "exchange-" + attempt);
                    if (attempt == 0) {
                        ticket = KwikTicketExchange.awaitTicket(peer);
                        assertEquals(1, peer.getNewSessionTickets().size());
                    } else if (attempt == 1) {
                        assertEcho(peer, "delivery-barrier");
                        assertTrue(peer.getNewSessionTickets().isEmpty());
                    }
                } finally {
                    peer.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void serverChecksBinderOnlyForEligibleTicket(QuicVersion version, boolean eligible) throws Exception {
        String alternate = "neta-quic-alt";
        var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
        settings.getSslConfig().setSniHostName(null);
        settings.getSslConfig().setAppProtocol(new String[] { alternate, KwikEndpoints.ALPN });
        var accepted = new java.util.concurrent.LinkedBlockingQueue<QuicChannel>();
        var manager = new NetManager();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoPipeline(), settings);
            KwikEndpoints.onConnection(listener, accepted::add);
            QuicSessionTicket original = null;
            for (int attempt = 0; attempt < (eligible ? 4 : 2); attempt++) {
                boolean incorrect = attempt == 1;
                String protocol = incorrect && !eligible ? alternate : KwikEndpoints.ALPN;
                var trace = new TlsTrace();
                var builder = KwikEndpoints.client(listener.getListenPort(), version).applicationProtocol(protocol).logger(trace);
                if (attempt > 0) {
                    var offered = QuicSessionTicketImpl.deserialize(original.serialize());
                    if (incorrect)
                        offered.getTlsSessionTicket().getPSK()[0] ^= 1;
                    builder.sessionTicket(offered);
                }
                var peer = builder.build();
                try {
                    if (incorrect && !eligible)
                        KwikTransportPeer.offerClientProtocols(peer, List.of(alternate, KwikEndpoints.ALPN));
                    if (incorrect && eligible) {
                        assertThrows(IOException.class, peer::connect);
                        assertEquals(0x133L, trace.closeCode.get(4, TimeUnit.SECONDS));
                        assertTrue(accepted.isEmpty());
                    } else {
                        peer.connect();
                        var connection = accepted.poll(4, TimeUnit.SECONDS);
                        assertNotNull(connection);
                        assertEquals(protocol, connection.getSslContext().getApplicationProtocol());
                        assertEquals(attempt == 2, peer.getServerCertificateChain().isEmpty());
                        assertEcho(peer, "exchange-" + attempt);
                    }
                    assertEquals(attempt > 0, trace.offeredTicket.get(3, TimeUnit.SECONDS));
                    if (incorrect) {
                        var hello = trace.hello.get(3, TimeUnit.SECONDS);
                        var psk = hello.getExtensions().stream().filter(ClientHelloPreSharedKeyExtension.class::isInstance).map(ClientHelloPreSharedKeyExtension.class::cast).findFirst().orElseThrow();
                        assertArrayEquals(original.getTlsSessionTicket().getTicket(), psk.getIdentities().get(0).getIdentity());
                        var key = original.getTlsSessionTicket().getPSK();
                        var state = new tech.kwik.agent15.engine.impl.TlsState(new tech.kwik.agent15.engine.impl.TranscriptHash(key.length), key, 16, key.length);
                        var prefix = java.util.Arrays.copyOf(hello.getBytes(), hello.getPskExtensionStartPosition() + psk.getBinderPosition());
                        assertFalse(java.util.Arrays.equals(state.computePskBinder(new byte[0], prefix), psk.getBinders().get(0).getHmac()));
                    }
                    if (attempt == 0)
                        original = KwikTicketExchange.awaitTicket(peer);
                } finally {
                    peer.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    enum Lifetime {
        ZERO,
        MAXIMUM,
        OVER_LIMIT,
        UINT32_MAX,
        WITHDRAW,
        WRAPPED_AGE,
        EXPIRES_DURING_TRUST
    }

    @ParameterizedTest
    @CsvSource({ "V1,ZERO", "V2,ZERO", "V1,MAXIMUM", "V2,MAXIMUM", "V1,OVER_LIMIT", "V2,OVER_LIMIT", "V1,UINT32_MAX", "V2,UINT32_MAX", "V1,WITHDRAW", "V2,WITHDRAW", "V1,WRAPPED_AGE", "V2,WRAPPED_AGE", "V1,EXPIRES_DURING_TRUST", "V2,EXPIRES_DURING_TRUST" })
    void clientAppliesTicketLifetimeAndUnsignedAge(QuicVersion version, Lifetime mode) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false).setStreamMode(QuicChannelMode.STREAM);
        int lifetime = switch (mode) {
            case ZERO, WITHDRAW -> 0;
            case MAXIMUM, WRAPPED_AGE -> 604_800;
            case OVER_LIMIT -> 604_801;
            case UINT32_MAX -> -1;
            case EXPIRES_DURING_TRUST -> 1;
        };
        boolean usable = mode == Lifetime.MAXIMUM || mode == Lifetime.WRAPPED_AGE;
        var trace = new KwikServerTicketTrace();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikTransportPeer.open(socket, version, (handler, parameters) -> {
        }, ticket -> {
            long ageAdd = mode == Lifetime.WRAPPED_AGE ? 0xffffffffL : ticket.getTicketAgeAdd();
            var modified = new NewSessionTicketMessage(lifetime, ageAdd, ticket.getTicketNonce(), ticket.getTicket(), 0xffffffffL);
            return mode == Lifetime.WITHDRAW ? List.of(ticket, modified) : List.of(modified);
        }, trace)) {
            installTicketEcho(server, trace.echoFailure);
            server.start();
            var address = (InetSocketAddress) socket.getLocalSocketAddress();
            exchangeWithKwik(manager, address, settings, trace, lifetime);
            trace.verify(false, false, false);
            if (mode == Lifetime.WITHDRAW) {
                int original = trace.ticket.get(3, TimeUnit.SECONDS).getTicketLifetime();
                assertTrue(original > 0);
                trace.awaitTicketAck(original);
            }
            boolean expiresDuringTrust = mode == Lifetime.EXPIRES_DURING_TRUST;
            assertEquals(usable || expiresDuringTrust ? 1 : 0, QuicTlsTestSupport.clientTicketCount(settings, address.getPort()));
            var trustChecks = new AtomicInteger();
            if (expiresDuringTrust) {
                delayFirstTrustCheck(settings, trustChecks);
            }
            long firstTicketAcknowledgedAt = System.nanoTime();
            if (mode == Lifetime.WRAPPED_AGE) {
                Thread.sleep(20);
            }
            trace.reset();
            exchangeWithKwik(manager, address, settings, trace, lifetime);
            trace.verify(usable, usable, false);
            if (expiresDuringTrust) {
                assertEquals(2, trustChecks.get());
            }
            if (mode == Lifetime.WRAPPED_AGE) {
                long encoded = trace.firstClientHello().getExtensions().stream().filter(ClientHelloPreSharedKeyExtension.class::isInstance).map(ClientHelloPreSharedKeyExtension.class::cast).findFirst().orElseThrow().getIdentities().get(0).getObfuscatedTicketAge();
                long elapsedAfterAck = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - firstTicketAcknowledgedAt);
                assertTrue(encoded + 1 >= 10 && encoded + 1 <= elapsedAfterAck + 1_000, "wrapped ticket age " + encoded);
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void delayFirstTrustCheck(net.hasor.neta.channel.transport.quic.QuicSoConfig settings, AtomicInteger checks) {
        var ssl = settings.getSslConfig();
        var delegate = (javax.net.ssl.X509TrustManager) ssl.getTrustManagers()[0];
        ssl.setTrustManagers(new javax.net.ssl.TrustManager[] { new javax.net.ssl.X509TrustManager() {
            public void checkServerTrusted(java.security.cert.X509Certificate[] chain, String authType) throws java.security.cert.CertificateException {
                delegate.checkServerTrusted(chain, authType);
                if (checks.incrementAndGet() == 1) {
                    try {
                        Thread.sleep(1100);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new java.security.cert.CertificateException(e);
                    }
                }
            }

            public void checkClientTrusted(java.security.cert.X509Certificate[] chain, String authType) throws java.security.cert.CertificateException {
                delegate.checkClientTrusted(chain, authType);
            }

            public java.security.cert.X509Certificate[] getAcceptedIssuers() {
                return delegate.getAcceptedIssuers();
            }
        } });
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void clientResumesAfterHelloRetryRequest(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var trace = new RetryTicketTrace();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikEndpoints.serverBuilder(socket, version, trace).withSupportedGroups(List.of(NamedGroup.secp256r1)).build()) {
            var echoFailure = new CompletableFuture<Void>();
            installTicketEcho(server, echoFailure);
            server.start();
            var address = (InetSocketAddress) socket.getLocalSocketAddress();
            var settings = KwikEndpoints.config(version, false).setStreamMode(QuicChannelMode.STREAM);
            exchangeWithKwik(manager, address, settings);
            trace.verify(false, false);
            assertTrue(QuicTlsTestSupport.hasClientTicket(settings, address.getPort()));
            trace.reset();
            exchangeWithKwik(manager, address, settings);
            trace.verify(true, true);
            echoFailure.getNow(null);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    void serverChecksClaimedTicketLifetimeAfterHelloRetryRequest(QuicVersion version, boolean expire) throws Exception {
        var manager = new NetManager();
        try {
            var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
            var clock = new AtomicLong(System.nanoTime());
            QuicTlsTestSupport.useServerTicketClock(settings, clock::get);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoPipeline(), settings);
            QuicSessionTicket ticket = null;
            for (int attempt = 0; attempt < 2; attempt++) {
                var trace = new RetryTicketTrace();
                var builder = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).preferredGroups(List.of(NamedGroup.secp384r1)).supportedGroups(List.of(NamedGroup.secp384r1, NamedGroup.secp256r1));
                var claimed = new AtomicInteger(-1);
                if (attempt == 1) {
                    assertEquals(1, QuicTlsTestSupport.serverTicketCount(listener));
                    builder.sessionTicket(ticket);
                    trace.onRetry = () -> {
                        claimed.set(QuicTlsTestSupport.serverTicketCount(listener));
                        clock.addAndGet(TimeUnit.DAYS.toNanos(1) - (expire ? 0 : 1));
                    };
                }
                var peer = builder.build();
                try {
                    peer.connect();
                    trace.verify(attempt == 1, attempt == 1 && !expire);
                    assertEcho(peer, "retry-ticket");
                    if (attempt == 0)
                        ticket = KwikTicketExchange.awaitTicket(peer);
                    else
                        assertEquals(0, claimed.get(), "ticket must already be claimed before ClientHello2");
                } finally {
                    peer.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class RetryTicketTrace extends NullLogger {
        private final Map<Long, ClientHello> hellos = new HashMap<>();
        private       HelloRetryRequest      retry;
        private       ServerHello            selected;
        private       Runnable               onRetry;

        synchronized void reset() {
            hellos.clear();
            retry = null;
            selected = null;
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            observe(packet);
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            packets.forEach(this::observe);
        }

        private synchronized void observe(QuicPacket packet) {
            if (!(packet instanceof InitialPacket))
                return;
            for (var frame : packet.getFrames()) {
                if (!(frame instanceof CryptoFrame crypto))
                    continue;
                var bytes = ByteBuffer.wrap(crypto.getStreamData());
                try {
                    if (bytes.get(0) == 1) {
                        hellos.putIfAbsent(crypto.getOffset(), ClientHello.parse(bytes, null));
                    } else if (bytes.get(0) == 2) {
                        var hello = ServerHello.parse(bytes, bytes.remaining());
                        if (hello instanceof HelloRetryRequest hrr && retry == null) {
                            retry = hrr;
                            if (onRetry != null)
                                onRetry.run();
                        } else if (hello instanceof ServerHello serverHello) {
                            selected = serverHello;
                        }
                    }
                } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                }
            }
        }

        synchronized void verify(boolean offered, boolean resumed) {
            assertNotNull(retry);
            assertEquals(NamedGroup.secp256r1, retry.getSelectedGroup().orElseThrow());
            assertNotNull(selected);
            var first = hellos.get(0L);
            assertNotNull(first);
            assertEquals(Set.of(0L, (long) first.getBytes().length), hellos.keySet());
            for (var hello : hellos.values()) {
                assertEquals(offered, hello.getExtensions().stream().anyMatch(ClientHelloPreSharedKeyExtension.class::isInstance));
            }
            var identities = selected.getExtensions().stream().filter(ServerPreSharedKeyExtension.class::isInstance).map(ServerPreSharedKeyExtension.class::cast).map(ServerPreSharedKeyExtension::getSelectedIdentity).toList();
            assertEquals(resumed ? List.of(0) : List.of(), identities);
        }
    }

    private static ServerConnector ticketServer(DatagramSocket socket, QuicVersion version, KwikServerTicketTrace trace, boolean retry) throws Exception {
        try {
            var limits = ServerConnectionConfig.builder().maxBidirectionalStreamBufferSize(1_000_000).maxUnidirectionalStreamBufferSize(1_000_000).maxConnectionBufferSize(10_000_000).maxOpenPeerInitiatedBidirectionalStreams(100).maxOpenPeerInitiatedUnidirectionalStreams(10).retryRequired(retry).build();
            var server = KwikEndpoints.serverBuilder(socket, version, trace).withConfiguration(limits).build();
            installTicketEcho(server, trace.echoFailure);
            server.start();
            return server;
        } catch (Exception failure) {
            socket.close();
            throw failure;
        }
    }

    private static void installTicketEcho(ServerConnector server, CompletableFuture<Void> echoFailure) {
        server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
            @Override
            public void acceptPeerInitiatedStream(QuicStream stream) {
                try {
                    byte[] request = stream.getInputStream().readNBytes("resumption-check\n".length());
                    stream.getOutputStream().write(request);
                    stream.getOutputStream().flush();
                } catch (IOException failure) {
                    echoFailure.completeExceptionally(failure);
                }
            }
        });
    }

    private static void exchangeWithKwik(NetManager manager, InetSocketAddress address, net.hasor.neta.channel.transport.quic.QuicSoConfig settings) throws Exception {
        exchangeWithKwik(manager, address, settings, null, 0);
    }

    private static void exchangeWithKwik(NetManager manager, InetSocketAddress address, net.hasor.neta.channel.transport.quic.QuicSoConfig settings, KwikServerTicketTrace trace, int lifetime) throws Exception {
        var echoed = new CompletableFuture<String>();
        var channel = (QuicChannel) manager.connectAsync(address, context -> {
            if (context.getChannel() instanceof QuicStreamChannel stream) {
                context.addLast(new net.hasor.neta.codec.QuicMessageByteBufDuplex());
                context.addLastDecoder(new LineBasedFrameHandler());
                context.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (event.getData() instanceof String message) {
                        echoed.complete(message);
                    }
                });
            }
        }, settings).get(8, TimeUnit.SECONDS);
        try {
            var stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
            stream.sendData("resumption-check\n").get(3, TimeUnit.SECONDS);
            try {
                assertEquals("resumption-check", echoed.get(5, TimeUnit.SECONDS));
            } catch (java.util.concurrent.TimeoutException timeout) {
                if (trace == null)
                    throw timeout;
                throw new AssertionError("Echo timed out on " + channel.getLocalAddr() + " -> " + address + ", stream " + stream.getStreamId() + ", Neta received stream bytes=" + QuicReceiveCreditTestSupport.received(channel) + ", " + trace.echoHistory(), timeout);
            }
            channel.ping(3000).get(4, TimeUnit.SECONDS);
            if (trace != null) {
                trace.awaitTicketAck(lifetime);
            }
        } finally {
            channel.close().get(4, TimeUnit.SECONDS);
        }
    }

    private static ProtoInitializer echoPipeline() {
        return context -> {
            if (context.getChannel() instanceof QuicStreamChannel stream) {
                context.addLast(new net.hasor.neta.codec.QuicMessageByteBufDuplex());
                context.addLastDecoder(new LineBasedFrameHandler());
                context.addLast(new StringDuplex());
                stream.subscribe(event -> stream.sendData(event.getData() + "\n"));
            }
        };
    }

    private static void assertEcho(QuicClientConnection peer, String payload) throws Exception {
        byte[] request = (payload + "\n").getBytes(US_ASCII);
        var stream = peer.createStream(true);
        stream.getOutputStream().write(request);
        stream.getOutputStream().flush();
        assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
    }

    private static final class TlsTrace extends NullLogger {
        final         Set<EncryptionLevel>           receivedLevels             = ConcurrentHashMap.newKeySet();
        final         AtomicInteger                  retries                    = new AtomicInteger();
        final         CompletableFuture<Long>        closeCode                  = new CompletableFuture<>();
        final         CompletableFuture<byte[]>      earlyStream                = new CompletableFuture<>();
        final         CompletableFuture<Long>        obfuscatedAge              = new CompletableFuture<>();
        final         CompletableFuture<String>      serverName                 = new CompletableFuture<>();
        final         CompletableFuture<ClientHello> hello                      = new CompletableFuture<>();
        final         CompletableFuture<Boolean>     offeredTicket              = new CompletableFuture<>();
        final         CompletableFuture<Void>        requestedClientCertificate = new CompletableFuture<>();
        private final byte[]                         serverHandshake            = new byte[16_384];
        private final BitSet                         received                   = new BitSet();
        private       int                            parsed;

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                if (packet.getEncryptionLevel() == EncryptionLevel.ZeroRTT) {
                    packet.getFrames().stream().filter(StreamFrame.class::isInstance).map(StreamFrame.class::cast).filter(frame -> frame.getOffset() == 0).findFirst().ifPresent(frame -> earlyStream.complete(frame.getStreamData()));
                }
                if (!offeredTicket.isDone() && packet.getEncryptionLevel() == EncryptionLevel.Initial) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof CryptoFrame crypto && crypto.getOffset() == 0) {
                            try {
                                var hello = ClientHello.parse(ByteBuffer.wrap(crypto.getStreamData()), null);
                                hello.getExtensions().stream().filter(ClientHelloPreSharedKeyExtension.class::isInstance).map(ClientHelloPreSharedKeyExtension.class::cast).findFirst().ifPresent(psk -> obfuscatedAge.complete(psk.getIdentities().get(0).getObfuscatedTicketAge()));
                                hello.getExtensions().stream().filter(ServerNameExtension.class::isInstance).map(ServerNameExtension.class::cast).findFirst().ifPresent(sni -> serverName.complete(sni.getHostName()));
                                this.hello.complete(hello);
                                offeredTicket.complete(hello.getExtensions().stream().anyMatch(PreSharedKeyExtension.class::isInstance));
                            } catch (Exception failure) {
                                offeredTicket.completeExceptionally(failure);
                            }
                        }
                    }
                }
            }
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            for (var frame : packet.getFrames()) {
                if (frame instanceof tech.kwik.core.frame.ConnectionCloseFrame close && close.hasTransportError()) {
                    closeCode.complete(close.getErrorCode());
                }
            }
            if (packet instanceof RetryPacket) {
                retries.incrementAndGet();
                return;
            }
            receivedLevels.add(packet.getEncryptionLevel());
            if (packet.getEncryptionLevel() != EncryptionLevel.Handshake) {
                return;
            }
            for (var frame : packet.getFrames()) {
                if (frame instanceof CryptoFrame crypto && crypto.getUpToOffset() <= serverHandshake.length) {
                    int offset = (int) crypto.getOffset();
                    System.arraycopy(crypto.getStreamData(), 0, serverHandshake, offset, crypto.getLength());
                    received.set(offset, offset + crypto.getLength());
                }
            }
            int available = received.nextClearBit(0);
            while (available - parsed >= 4) {
                int size = ((serverHandshake[parsed + 1] & 255) << 16) | ((serverHandshake[parsed + 2] & 255) << 8) | (serverHandshake[parsed + 3] & 255);
                if (available - parsed - 4 < size) {
                    break;
                }
                if (serverHandshake[parsed] == 13) {
                    requestedClientCertificate.complete(null);
                }
                parsed += 4 + size;
            }
        }
    }
}
