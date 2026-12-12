/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.BiConsumer;
import javax.net.ssl.TrustManagerFactory;
import javax.security.auth.x500.X500Principal;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.AbstractSoTest;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslClientAuth;
import net.hasor.neta.codec.ssl.SslConfig;
import org.bouncycastle.asn1.x509.ExtendedKeyUsage;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

class QuicLoopbackTlsTest {
    @Test
    void v2OptionalReauthenticatesSecondClientWithDifferentCertificate() throws Exception {
        var server = QuicTlsTestSupport.serverConfig();
        var template = server.getCertChainDirect()[0];
        var rsa = clientIdentity(template, template.getSubjectX500Principal(), template.getPublicKey(), server.getPrivateKeyDirect(), "SHA256withRSA");
        var keys = KeyPairGenerator.getInstance("EC");
        keys.initialize(new ECGenParameterSpec("secp256r1"));
        var pair = keys.generateKeyPair();
        var ec = clientIdentity(template, new X500Principal("CN=second QUIC client"), pair.getPublic(), pair.getPrivate(), "SHA256withECDSA");
        var trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("rsa", rsa.getCertChainDirect()[0]);
        trust.setCertificateEntry("ec", ec.getCertChainDirect()[0]);
        var factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(trust);
        var tls = new SslConfig();
        tls.setTrustManagers(factory.getTrustManagers());
        tls.setClientAuth(SslClientAuth.OPTIONAL);
        tls.setAppProtocol(server.getAppProtocol());
        tls.setPrivateKeyDirect(server.getPrivateKeyDirect());
        tls.setCertChainDirect(server.getCertChainDirect());

        var manager = new NetManager();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echo(), config(QuicVersion.V2, tls).setTicketPolicy(QuicTicketPolicy.ACCEPT));
            var accepted = new LinkedBlockingQueue<QuicChannel>();
            listener.onAccept(ch -> accepted.add((QuicChannel) ch));
            var addr = new InetSocketAddress("127.0.0.1", listener.getListenPort());
            for (var identity : List.of(rsa, ec)) {
                var settings = config(QuicVersion.V2, identity);
                var reply = new CompletableFuture<byte[]>();
                var client = (QuicChannel) manager.connectAsync(addr, receiver((id, bytes) -> reply.complete(bytes)), settings).get(5, SECONDS);
                try {
                    var peer = accepted.poll(5, SECONDS);
                    assertNotNull(peer);
                    assertEquals(((InetSocketAddress) client.getLocalAddr()).getPort(), ((InetSocketAddress) peer.getRemoteAddr()).getPort());
                    for (var end : List.of(client, peer)) {
                        var hs = end.asyncChannel().getHandshake();
                        assertEquals(QuicVersion.V2, hs.getQuicVersion());
                        assertFalse(hs.getTlsEngine().isSessionResumed());
                    }
                    assertArrayEquals(identity.getCertChainDirect(), peer.getSslContext().getPeerCertificates());
                    assertArrayEquals(identity.getCertChainDirect(), client.getSslContext().getLocalCertificates());
                    assertArrayEquals(server.getCertChainDirect(), client.getSslContext().getPeerCertificates());
                    assertArrayEquals(server.getCertChainDirect(), peer.getSslContext().getLocalCertificates());
                    byte[] data = identity.getCertChainDirect()[0].getEncoded();
                    client.sendData(QuicMessage.of(0, ByteBuf.wrap(data), true)).get(5, SECONDS);
                    assertArrayEquals(data, reply.get(5, SECONDS));
                    if (identity == rsa) {
                        awaitTicket(settings, addr.getPort());
                    }
                } finally {
                    client.close().get(5, SECONDS);
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,false,false", "false,true,false", "true,false,false", "true,true,false", "false,false,true", "false,true,true", "true,false,true", "true,true,true" })
    void streamSurvivesKeyUpdate(boolean v2, boolean serverInitiates, boolean manual) throws Exception {
        var version = v2 ? QuicVersion.V2 : QuicVersion.V1;
        var manager = new NetManager();
        try {
            var accepted = new CompletableFuture<QuicChannel>();
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echo(), config(version, QuicTlsTestSupport.serverConfig()).setTicketPolicy(QuicTicketPolicy.REJECT));
            listener.onAccept(ch -> accepted.complete((QuicChannel) ch));
            var reply = new CompletableFuture<byte[]>();
            var client = (QuicChannel) manager.connectAsync(new InetSocketAddress("127.0.0.1", listener.getListenPort()), receiver((id, bytes) -> reply.complete(bytes)), config(version, QuicTlsTestSupport.clientConfig())).get(5, SECONDS);
            var server = accepted.get(5, SECONDS);
            client.sendData(QuicMessage.of(0, ByteBuf.wrap(new byte[] { 11 }))).get(5, SECONDS);
            client.ping(5000).get(5, SECONDS);
            server.ping(5000).get(5, SECONDS);
            var initiator = serverInitiates ? server : client;
            if (manual) {
                assertTrue(initiator.requestKeyUpdate());
                assertFalse(initiator.requestKeyUpdate());
            } else {
                QuicKeyUpdateTestSupport.reachUpdateThreshold(initiator);
            }
            initiator.ping(5000).get(5, SECONDS);
            client.sendData(QuicMessage.of(0, ByteBuf.wrap(new byte[] { 22 }), true)).get(5, SECONDS);
            assertArrayEquals(new byte[] { 11, 22 }, reply.get(5, SECONDS));
            for (var end : List.of(client, server)) {
                var hs = end.asyncChannel().getHandshake();
                synchronized (hs) {
                    assertEquals(1L, hs.applicationKeys().getReadGeneration());
                    assertEquals(1L, hs.applicationKeys().getWriteGeneration());
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,false,default", "false,true,default", "true,false,default", "true,true,default", "false,true,allow", "false,true,decline-local", "true,true,decline-remote" })
    void resumedStreamReportsActualProtection(boolean v2, boolean accept, String clientMode) throws Exception {
        var version = v2 ? QuicVersion.V2 : QuicVersion.V1;
        var settings = config(version, QuicTlsTestSupport.clientConfig());
        var manager = new NetManager();
        var source = new CompletableFuture<Boolean>();
        var decisions = new java.util.concurrent.atomic.AtomicInteger();
        var clientCalls = new java.util.concurrent.CopyOnWriteArrayList<String>();
        if (!"default".equals(clientMode)) {
            settings.setTicketPolicy(new QuicTicketPolicy() {
                @Override
                public QuicTicketDecision decideTicket(QuicTicketContext context) {
                    clientCalls.add("decide");
                    return "decline-local".equals(clientMode) ? QuicTicketDecision.REJECT : QuicTicketDecision.ALLOW;
                }

                @Override
                public boolean acceptRemoteTicket(QuicTicketContext context, Optional<byte[]> savedSnapshot) {
                    assertTrue(savedSnapshot.isEmpty());
                    clientCalls.add("accept");
                    return "allow".equals(clientMode);
                }
            });
        }
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                var channel = (QuicChannel) ctx.getChannel();
                channel.subscribe(event -> {
                    if (event.getData() instanceof QuicMessage message) {
                        try {
                            source.complete(message.is0RTT());
                            channel.sendData(QuicMessage.of(message.streamId(), ByteBuf.wrap(message.content().asByteArray()), message.isFin()));
                        } finally {
                            message.release();
                        }
                    }
                });
            }, config(version, QuicTlsTestSupport.serverConfig()).setTicketPolicy(new QuicTicketPolicy() {
                @Override
                public QuicTicketDecision decideTicket(QuicTicketContext context) {
                    return QuicTicketDecision.ALLOW;
                }

                @Override
                public boolean acceptRemoteTicket(QuicTicketContext context, Optional<byte[]> savedSnapshot) {
                    decisions.incrementAndGet();
                    return accept;
                }
            }));
            var addr = new InetSocketAddress("127.0.0.1", listener.getListenPort());
            var first = (QuicChannel) manager.connectAsync(addr, ctx -> {
            }, settings).get(5, SECONDS);
            awaitTicket(settings, addr.getPort());
            first.close().get(5, SECONDS);
            byte[] data = { 42 };
            settings.setEarlyData(QuicEarlyData.bidirectional(data).fin());
            var reply = new CompletableFuture<byte[]>();
            var resumed = (QuicChannel) manager.connectAsync(addr, receiver((id, bytes) -> reply.complete(bytes)), settings).get(5, SECONDS);
            assertTrue(resumed.asyncChannel().getHandshake().getTlsEngine().isSessionResumed());
            boolean offeredEarly = "default".equals(clientMode) || "allow".equals(clientMode);
            assertEquals(offeredEarly && accept, source.get(5, SECONDS));
            assertEquals(offeredEarly ? 1 : 0, decisions.get());
            var expectedCalls = switch (clientMode) {
                case "default" -> java.util.List.of();
                case "decline-local" -> java.util.List.of("decide");
                default -> java.util.List.of("decide", "accept");
            };
            assertEquals(expectedCalls, clientCalls);
            assertArrayEquals(data, reply.get(5, SECONDS));
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void activeMigrationContinuesTheOpenStream(boolean v2) throws Exception {
        var version = v2 ? QuicVersion.V2 : QuicVersion.V1;
        var manager = new NetManager();
        try {
            var accepted = new CompletableFuture<QuicChannel>();
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echo(), config(version, QuicTlsTestSupport.serverConfig()).setTicketPolicy(QuicTicketPolicy.REJECT));
            listener.onAccept(ch -> accepted.complete((QuicChannel) ch));
            var reply = new CompletableFuture<byte[]>();
            var addr = new InetSocketAddress("127.0.0.1", listener.getListenPort());
            var client = (QuicChannel) manager.connectAsync(addr, receiver((id, bytes) -> reply.complete(bytes)), config(version, QuicTlsTestSupport.clientConfig())).get(5, SECONDS);
            var peer = accepted.get(5, SECONDS);
            var oldPort = ((InetSocketAddress) peer.getRemoteAddr()).getPort();
            client.sendData(QuicMessage.of(0, ByteBuf.wrap(new byte[] { 1 }))).get(5, SECONDS);
            client.ping(5000).get(5, SECONDS);
            AbstractSoTest.waitFor(() -> QuicPathTestSupport.hasUnusedPeerCid(client), 5000);
            assertTrue(QuicPathTestSupport.hasUnusedPeerCid(client));
            client.migrate().get(5, SECONDS);
            var newPort = ((InetSocketAddress) client.getLocalAddr()).getPort();
            assertNotEquals(oldPort, newPort);
            client.sendData(QuicMessage.of(0, ByteBuf.wrap(new byte[] { 2 }), true)).get(5, SECONDS);
            assertArrayEquals(new byte[] { 1, 2 }, reply.get(5, SECONDS));
            client.ping(5000).get(5, SECONDS);
            assertEquals(newPort, ((InetSocketAddress) peer.getRemoteAddr()).getPort());
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void earlyAndNormalDatagramsRetainPayloadAndProtection(boolean v2) throws Exception {
        var version = v2 ? QuicVersion.V2 : QuicVersion.V1;
        var manager = new NetManager();
        var messages = new LinkedBlockingQueue<String>();
        var settings = config(version, QuicTlsTestSupport.clientConfig()).setTpInitialDatagramFrameMaxData(1200);
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicDatagramChannel datagrams) {
                    datagrams.subscribe(e -> e.isInbound() && e.isSuccess(), SubscribeMode.SYNC, event -> {
                        var message = (QuicDatagramMessage) event.getData();
                        try {
                            messages.add(java.util.Arrays.toString(message.content().asByteArray()) + "/" + message.is0RTT());
                        } finally {
                            message.release();
                        }
                    });
                }
            }, config(version, QuicTlsTestSupport.serverConfig()).setTpInitialDatagramFrameMaxData(1200).setTicketPolicy(QuicTicketPolicy.ACCEPT));
            var addr = new InetSocketAddress("127.0.0.1", listener.getListenPort());
            var first = (QuicChannel) manager.connectAsync(addr, ctx -> {
            }, settings).get(5, SECONDS);
            awaitTicket(settings, addr.getPort());
            first.close().get(5, SECONDS);
            settings.setEarlyData(QuicEarlyData.datagram(new byte[] { 1 }));
            var resumed = (QuicChannel) manager.connectAsync(addr, ctx -> {
            }, settings).get(5, SECONDS);
            assertTrue(resumed.asyncChannel().getHandshake().getTlsEngine().isSessionResumed());
            assertEquals("[1]/true", messages.poll(5, SECONDS));
            resumed.openDatagramChannel().get(5, SECONDS).sendData(ByteBuf.wrap(new byte[] { 2 })).get(5, SECONDS);
            assertEquals("[2]/false", messages.poll(5, SECONDS));
        } finally {
            manager.shutdown();
        }
    }

    private static void awaitTicket(QuicSoConfig settings, int port) throws Exception {
        long start = System.nanoTime();
        while (!QuicTlsTestSupport.hasClientTicket(settings, port) && System.nanoTime() - start < SECONDS.toNanos(5)) {
            Thread.sleep(5);
        }
        assertTrue(QuicTlsTestSupport.hasClientTicket(settings, port));
    }

    private static SslCertConfig clientIdentity(X509Certificate template, X500Principal subject, PublicKey publicKey, PrivateKey privateKey, String algorithm) throws Exception {
        var builder = new JcaX509v3CertificateBuilder(subject, BigInteger.ONE, template.getNotBefore(), template.getNotAfter(), subject, publicKey);
        builder.addExtension(Extension.extendedKeyUsage, false, new ExtendedKeyUsage(KeyPurposeId.id_kp_clientAuth));
        var leaf = new JcaX509CertificateConverter().getCertificate(builder.build(new JcaContentSignerBuilder(algorithm).build(privateKey)));
        var identity = QuicTlsTestSupport.clientConfig();
        identity.setCertChainDirect(new X509Certificate[] { leaf });
        identity.setPrivateKeyDirect(privateKey);
        return identity;
    }

    private static QuicSoConfig config(QuicVersion version, SslCertConfig tls) {
        var settings = new QuicSoConfig().setQuicVersion(version).setStreamMode(QuicChannelMode.CHANNEL);
        settings.setSslConfig(tls);
        return settings;
    }

    private static ProtoInitializer echo() {
        return ctx -> receiver((id, bytes) -> ((QuicChannel) ctx.getChannel()).sendData(QuicMessage.of(id, ByteBuf.wrap(bytes), true))).config(ctx);
    }

    private static ProtoInitializer receiver(BiConsumer<Long, byte[]> finished) {
        return ctx -> {
            var received = new ByteArrayOutputStream();
            ctx.getChannel().subscribe(event -> {
                if (event.getData() instanceof QuicMessage message) {
                    try {
                        if (message.content() != null) {
                            received.writeBytes(message.content().asByteArray());
                        }
                        if (message.isFin()) {
                            finished.accept(message.streamId(), received.toByteArray());
                        }
                    } finally {
                        message.release();
                    }
                }
            });
        };
    }
}
