/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.math.BigInteger;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.security.cert.CertPathValidatorException;
import java.security.cert.CertificateException;
import java.security.cert.PKIXReason;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import javax.security.auth.x500.X500Principal;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.codec.ssl.SslClientAuth;
import net.hasor.neta.codec.ssl.SslUtils;
import org.bouncycastle.asn1.x509.*;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509CertificateHolder;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.agent15.TlsConstants.SignatureScheme;
import tech.kwik.agent15.extension.SignatureAlgorithmsExtension;
import tech.kwik.agent15.handshake.ClientHello;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static net.hasor.neta.channel.transport.quic.real.handshake.KwikTlsCertificates.*;
import static net.hasor.neta.channel.transport.quic.real.handshake.KwikTlsExchange.*;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikServerCertificateInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,sha256", "V2,sha256", "V1,sha384", "V2,sha384", "V1,unknown", "V2,unknown", "V1,empty", "V2,empty", "V1,rsa-sha256", "V2,rsa-sha256", "V1,rsa-sha384", "V2,rsa-sha384", "V1,expired", "V2,future", "V1,clientOnly", "V2,clientOnly", "V1,noAlternate", "V2,noAlternate" })
    void serverCertificateSelection(QuicVersion version, String scenario) throws Exception {
        var settings = KwikEndpoints.config(version, true);
        var tls = settings.getSslConfig();
        var rsaKey = tls.getPrivateKeyDirect();
        char[] password = "test-password".toCharArray();
        var store = KeyStore.getInstance("JKS");
        store.load(null, null);
        boolean missing = scenario.equals("noAlternate");
        boolean ineligible = missing || List.of("clientOnly", "expired", "future").contains(scenario);
        String primary = missing ? "clientOnly" : ineligible ? scenario : "rsa256";
        String alternate = scenario.startsWith("rsa-") || ineligible ? "rsa384" : "ec384";
        store.setKeyEntry("rsa", rsaKey, password, new X509Certificate[] { selectionCertificates.get(primary) });
        if (!missing) {
            store.setKeyEntry("alternate", alternate.equals("ec384") ? ecKey : rsaKey, password, new X509Certificate[] { selectionCertificates.get(alternate) });
        }
        tls.setCertChainDirect(null);
        tls.setPrivateKeyDirect(null);
        tls.setKeyPassword(String.valueOf(password));
        tls.setKeyStore(store);
        String offer = missing ? "default" : ineligible ? "sha256" : scenario.replace("rsa-", "");
        var expected = selectionCertificates.get(ineligible || !offer.equals("sha256") ? alternate : primary);
        var manager = new NetManager();
        var trace = new CloseCodeTrace();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoInNeta(), settings);
            var peer = KwikEndpoints.client(listener.getListenPort(), version, selectionCa).logger(trace).build();
            try {
                switch (offer) {
                    case "sha256" -> KwikTransportPeer.offerCertificateSignatureSchemes(peer, 0x0401);
                    case "sha384" -> KwikTransportPeer.offerCertificateSignatureSchemes(peer, 0x0501);
                    case "unknown" -> KwikTransportPeer.offerCertificateSignatureSchemes(peer, 0x7a7a);
                    case "default" -> {
                    }
                    case "empty" -> KwikTransportPeer.offerCertificateSignatureSchemes(peer);
                    default -> throw new IllegalArgumentException(offer);
                }
                if (missing || offer.equals("empty")) {
                    assertThrows(IOException.class, peer::connect);
                    assertEquals(missing ? 0x128L : 0x132L, trace.code.get(4, TimeUnit.SECONDS));
                    return;
                }
                verifySelectedIdentity(peer, expected);
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,authority", "V2,authority", "V1,noSignature", "V2,noSignature", "V1,x509v1", "V2,x509v1" })
    void serverCertificateAuthorityAndLocalUsage(QuicVersion version, String scenario) throws Exception {
        var settings = KwikEndpoints.config(version, true);
        var tls = settings.getSslConfig();
        boolean authority = scenario.equals("authority");
        var selected = tls.getCertChainDirect()[0];
        if (authority) {
            var store = KeyStore.getInstance("JKS");
            store.load(null, null);
            char[] password = "test-password".toCharArray();
            store.setKeyEntry("rsa", tls.getPrivateKeyDirect(), password, tls.getCertChainDirect());
            store.setKeyEntry("ec", ecKey, password, new X509Certificate[] { selectionCertificates.get("ec384") });
            tls.setKeyStore(store);
            tls.setKeyPassword(String.valueOf(password));
            tls.setPrivateKeyDirect(null);
            tls.setCertChainDirect(null);
        } else if (scenario.equals("x509v1")) {
            try (var cert = getClass().getResourceAsStream("/ssl/ca/client.crt"); var key = getClass().getResourceAsStream("/ssl/ca/client.pem")) {
                tls.setCertChainDirect(SslUtils.toX509Certificates(cert));
                assertEquals(1, tls.getCertChainDirect()[0].getVersion());
                tls.setPrivateKeyDirect(SslUtils.toPrivateKey(key, null));
            }
        } else {
            var cert = selectionCertificates.get("noSignature");
            assertFalse(cert.getKeyUsage()[0]);
            tls.setCertChainDirect(new X509Certificate[] { cert });
        }
        var manager = new NetManager();
        var trace = new CloseCodeTrace();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoInNeta(), settings);
            var peer = KwikEndpoints.client(listener.getListenPort(), version, selected).logger(trace).build();
            try {
                if (!authority) {
                    assertThrows(IOException.class, peer::connect);
                    assertEquals(0x128L, trace.code.get(4, TimeUnit.SECONDS));
                    return;
                }
                KwikTransportPeer.addClientExtension(peer, new tech.kwik.agent15.extension.CertificateAuthoritiesExtension(selected.getIssuerX500Principal()));
                verifySelectedIdentity(peer, selected);
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void authenticatesLeafAndIssuerCertificateEntries(QuicVersion version, boolean netaServer) throws Exception {
        var chain = new X509Certificate[] { selectionCertificates.get("rsa256"), selectionCa };
        var settings = KwikEndpoints.config(version, netaServer);
        var manager = new NetManager();
        try {
            if (netaServer) {
                settings.getSslConfig().setCertChainDirect(chain);
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoInNeta(), settings);
                var peer = KwikEndpoints.client(listener.getListenPort(), version, selectionCa).build();
                try {
                    verifySelectedIdentity(peer, chain[0]);
                    assertEquals(List.of(chain), peer.getServerCertificateChain());
                } finally {
                    peer.close();
                }
            } else {
                var roots = KeyStore.getInstance("PKCS12");
                roots.load(null, null);
                roots.setCertificateEntry("issuer", selectionCa);
                var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trust.init(roots);
                settings.getSslConfig().setTrustManagers(trust.getTrustManagers());
                var identity = QuicTlsTestSupport.serverConfig();
                identity.setCertChainDirect(chain);
                try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikEndpoints.serverBuilder(socket, version, new NullLogger(), identity).build()) {
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
                    });
                    server.start();
                    var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    }, settings).get(5, TimeUnit.SECONDS);
                    assertArrayEquals(chain, channel.getSslContext().getPeerCertificates());
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void clientAcceptsCertificateVerifyMatchingPeerCredential(QuicVersion version, boolean rsa) throws Exception {
        var settings = KwikEndpoints.config(version, false);
        var serverTls = QuicTlsTestSupport.serverConfig();
        if (!rsa) {
            serverTls.setCertChainDirect(new X509Certificate[] { ecCertificate });
            serverTls.setPrivateKeyDirect(ecKey);
            var roots = KeyStore.getInstance("PKCS12");
            roots.load(null, null);
            roots.setCertificateEntry("kwik", ecCertificate);
            var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(roots);
            settings.getSslConfig().setTrustManagers(trust.getTrustManagers());
        }
        var manager = new NetManager();
        var trace = new InitialHelloTrace();
        var kwikBytes = new CompletableFuture<byte[]>();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikEndpoints.serverBuilder(socket, version, trace, serverTls).build()) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> echoInKwik(kwikBytes));
            server.start();
            var echoed = new CompletableFuture<byte[]>();
            var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> readSingleStream((QuicChannel) ctx.getChannel(), (stream, bytes) -> echoed.complete(bytes)), settings).get(5, TimeUnit.SECONDS);
            assertEquals(serverTls.getCertChainDirect()[0], channel.getSslContext().getPeerCertificates()[0]);
            var hello = ClientHello.parse(trace.message.get(2, TimeUnit.SECONDS), null);
            var signatures = hello.getExtensions().stream().filter(SignatureAlgorithmsExtension.class::isInstance).map(SignatureAlgorithmsExtension.class::cast).findFirst().orElseThrow();
            assertTrue(signatures.getSignatureAlgorithms().contains(SignatureScheme.rsa_pkcs1_sha256));
            assertEquals(signatureScheme(rsa), certificateVerify(trace.awaitFinished()));
            channel.sendData(QuicMessage.of(channel.allocateBidiStreamId(), ByteBuf.wrap(ECHO), true)).get(3, TimeUnit.SECONDS);
            assertArrayEquals(ECHO, kwikBytes.get(3, TimeUnit.SECONDS));
            assertArrayEquals(ECHO, echoed.get(3, TimeUnit.SECONDS));
            channel.close().get(4, TimeUnit.SECONDS);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    void clientChecksWeakCertificateSignatureWhenValidatingPath(QuicVersion version, boolean trustedLeaf) throws Exception {
        var settings = KwikEndpoints.config(version, false);
        var serverTls = QuicTlsTestSupport.serverConfig();
        serverTls.setCertChainDirect(new X509Certificate[] { weakSignatureLeaf });
        var roots = KeyStore.getInstance("PKCS12");
        roots.load(null, null);
        roots.setCertificateEntry("anchor", trustedLeaf ? weakSignatureLeaf : selectionCa);
        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(roots);
        settings.getSslConfig().setTrustManagers(trust.getTrustManagers());

        var manager = new NetManager();
        var trace = new CloseCodeTrace();
        var initialized = new AtomicBoolean();
        var echoed = new CompletableFuture<byte[]>();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            var peer = KwikEndpoints.serverBuilder(socket, version, trace, serverTls).build();
            try {
                peer.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
                    @Override
                    public void acceptPeerInitiatedStream(QuicStream stream) {
                        try {
                            stream.getOutputStream().write(stream.getInputStream().readAllBytes());
                            stream.getOutputStream().close();
                        } catch (IOException failure) {
                            echoed.completeExceptionally(failure);
                        }
                    }
                });
                peer.start();
                var attempt = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    initialized.set(true);
                    readSingleStream((QuicChannel) ctx.getChannel(), (stream, bytes) -> echoed.complete(bytes));
                }, settings);
                if (trustedLeaf) {
                    var channel = (QuicChannel) attempt.get(5, TimeUnit.SECONDS);
                    channel.sendData(QuicMessage.of(channel.allocateBidiStreamId(), ByteBuf.wrap(ECHO), true)).get(3, TimeUnit.SECONDS);
                    assertArrayEquals(ECHO, echoed.get(3, TimeUnit.SECONDS));
                    assertTrue(initialized.get());
                } else {
                    var rejected = assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
                    assertInstanceOf(CertificateException.class, rejected.getCause());
                    assertEquals(0x12aL, trace.code.get(4, TimeUnit.SECONDS));
                    assertFalse(initialized.get());
                }
            } finally {
                if (trustedLeaf) {
                    peer.close();
                } else {
                    KwikEndpoints.closeTestServer(peer);
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void peerCertificateRequiresX509VersionThree(QuicVersion version, boolean netaServer) throws Exception {
        var identity = QuicTlsTestSupport.serverConfig();
        try (var cert = getClass().getResourceAsStream("/ssl/ca/client.crt"); var key = getClass().getResourceAsStream("/ssl/ca/client.pem")) {
            identity.setCertChainDirect(SslUtils.toX509Certificates(cert));
            identity.setPrivateKeyDirect(SslUtils.toPrivateKey(key, null));
        }
        var leaf = identity.getCertChainDirect()[0];
        assertEquals(1, leaf.getVersion());
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, netaServer);
        var initialized = new AtomicBoolean();
        var trace = new CloseCodeTrace();
        try {
            if (netaServer) {
                // Trust only the fixture CA. The system root list can exceed Kwik's CRYPTO reordering window.
                var roots = KeyStore.getInstance(KeyStore.getDefaultType());
                roots.load(null, null);
                try (var ca = getClass().getResourceAsStream("/ssl/ca/ca.crt")) {
                    roots.setCertificateEntry("client-ca", SslUtils.toX509Certificates(ca)[0]);
                }
                var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trust.init(roots);
                settings.getSslConfig().setTrustManagers(trust.getTrustManagers());
                settings.setSslConfig(clientAuth(settings.getSslConfig(), SslClientAuth.REQUIRE));
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> initialized.set(true), settings);
                var peer = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).build();
                try {
                    KwikTransportPeer.useClientIdentity(peer, leaf, identity.getPrivateKeyDirect());
                    try {
                        peer.connect();
                    } catch (java.net.ConnectException ignored) {
                        // The alert may arrive before Kwik returns from connect.
                    }
                    assertEquals(0x12bL, trace.code.get(4, TimeUnit.SECONDS));
                } finally {
                    peer.close();
                }
            } else {
                try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
                    var server = KwikEndpoints.serverBuilder(socket, version, trace, identity).build();
                    try {
                        server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
                        });
                        server.start();
                        var attempt = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), settings);
                        var failure = assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
                        assertInstanceOf(javax.net.ssl.SSLHandshakeException.class, failure.getCause());
                        assertEquals(0x12bL, trace.code.get(4, TimeUnit.SECONDS));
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

    @ParameterizedTest
    @CsvSource({ "V1,true,REVOKED,300", "V2,false,REVOKED,300", "V2,true,NO_TRUST_ANCHOR,304", "V1,false,NO_TRUST_ANCHOR,304", "V1,true,EXPIRED,301", "V2,false,NOT_YET_VALID,301", "V2,true,INVALID_SIGNATURE,298", "V1,false,INVALID_SIGNATURE,298", "V1,true,futureClient,301", "V2,true,expiredClient,301" })
    void peerReceivesCertificateFailure(QuicVersion version, boolean netaServer, String reason, long code) throws Exception {
        var settings = KwikEndpoints.config(version, netaServer);
        boolean usesValidity = reason.endsWith("Client");
        var calls = new AtomicInteger();
        if (usesValidity) {
            var roots = KeyStore.getInstance("PKCS12");
            roots.load(null, null);
            roots.setCertificateEntry("issuer", selectionCa);
            var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(roots);
            settings.getSslConfig().setTrustManagers(trust.getTrustManagers());
        } else {
            CertPathValidatorException.Reason cause = reason.equals("NO_TRUST_ANCHOR") ? PKIXReason.NO_TRUST_ANCHOR : CertPathValidatorException.BasicReason.valueOf(reason);
            settings.getSslConfig().setTrustManagers(new TrustManager[] { new X509TrustManager() {
                @Override
                public void checkClientTrusted(X509Certificate[] chain, String type) throws CertificateException {
                    calls.incrementAndGet();
                    throw new CertificateException(new CertPathValidatorException("test PKIX failure", null, null, -1, cause));
                }

                @Override
                public void checkServerTrusted(X509Certificate[] chain, String type) throws CertificateException {
                    checkClientTrusted(chain, type);
                }

                @Override
                public X509Certificate[] getAcceptedIssuers() {
                    return new X509Certificate[0];
                }
            } });
        }
        var initialized = new AtomicBoolean();
        ProtoInitializer initializer = ctx -> initialized.set(true);
        var trace = new CloseCodeTrace();
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            if (netaServer) {
                settings.setSslConfig(clientAuth(settings.getSslConfig(), SslClientAuth.REQUIRE));
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, settings);
                var clientIdentity = selectionCertificates.get(usesValidity ? reason : "client");
                var peer = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).clientCertificate(clientIdentity).clientCertificateKey(QuicTlsTestSupport.serverConfig().getPrivateKeyDirect()).build();
                try {
                    // Kwik may finish its local flight before it receives the server's TLS alert.
                    try {
                        peer.connect();
                    } catch (java.net.ConnectException ignored) {
                    }
                    assertEquals(code, trace.code.get(4, TimeUnit.SECONDS));
                } finally {
                    peer.close();
                }
            } else {
                var peer = KwikEndpoints.server(socket, version, trace);
                try {
                    peer.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
                    });
                    peer.start();
                    var attempt = manager.connectAsync(socket.getLocalSocketAddress(), initializer, settings);
                    var rejection = assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
                    assertInstanceOf(CertificateException.class, rejection.getCause());
                    assertEquals(code, trace.code.get(4, TimeUnit.SECONDS));
                } finally {
                    KwikEndpoints.closeTestServer(peer);
                }
            }
            assertFalse(initialized.get());
            if (!usesValidity) {
                assertEquals(1, calls.get());
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,trust", "V2,trust", "V1,expired", "V2,expired", "V1,future", "V2,future", "V1,noSignature", "V2,noSignature", "V1,noSan", "V2,noSan", "V1,clientOnly", "V2,clientOnly" })
    void rejectsUnacceptableServerCertificate(QuicVersion version, String mode) throws Exception {
        var settings = KwikEndpoints.config(version, false);
        var serverTls = QuicTlsTestSupport.serverConfig();
        var calls = new AtomicInteger();
        if ("trust".equals(mode)) {
            settings.getSslConfig().setTrustManagers(new TrustManager[] { new X509TrustManager() {
                @Override
                public void checkClientTrusted(X509Certificate[] chain, String type) throws CertificateException {
                    throw new CertificateException("unexpected client authentication");
                }

                @Override
                public void checkServerTrusted(X509Certificate[] chain, String type) throws CertificateException {
                    calls.incrementAndGet();
                    assertArrayEquals(serverTls.getCertChainDirect(), chain);
                    throw new CertificateException("application rejected server");
                }

                @Override
                public X509Certificate[] getAcceptedIssuers() {
                    return new X509Certificate[0];
                }
            } });
        } else {
            var base = serverTls.getCertChainDirect()[0];
            var now = Instant.now();
            var from = Date.from(now.plus("future".equals(mode) ? 1 : -2, ChronoUnit.DAYS));
            var to = Date.from(now.plus("expired".equals(mode) ? -1 : 2, ChronoUnit.DAYS));
            var signer = new JcaContentSignerBuilder("SHA256withRSA").build(serverTls.getPrivateKeyDirect());
            var converter = new JcaX509CertificateConverter();
            X509Certificate issuer = null;
            if ("clientOnly".equals(mode)) {
                var caName = new X500Principal("CN=QUIC test issuer");
                var ca = new JcaX509v3CertificateBuilder(caName, BigInteger.TWO, from, to, caName, base.getPublicKey());
                ca.addExtension(Extension.basicConstraints, true, new BasicConstraints(true));
                ca.addExtension(Extension.keyUsage, true, new KeyUsage(KeyUsage.keyCertSign));
                issuer = converter.getCertificate(ca.build(signer));
            }
            var issuerName = issuer == null ? base.getSubjectX500Principal() : issuer.getSubjectX500Principal();
            var builder = new JcaX509v3CertificateBuilder(issuerName, BigInteger.ONE, from, to, base.getSubjectX500Principal(), base.getPublicKey());
            var extensions = new JcaX509CertificateHolder(base).getExtensions();
            if (!"noSan".equals(mode)) {
                builder.addExtension(extensions.getExtension(Extension.subjectAlternativeName));
            }
            if ("clientOnly".equals(mode)) {
                builder.addExtension(Extension.extendedKeyUsage, false, new ExtendedKeyUsage(KeyPurposeId.id_kp_clientAuth));
            } else {
                builder.addExtension(extensions.getExtension(Extension.extendedKeyUsage));
            }
            builder.addExtension(Extension.keyUsage, false, new KeyUsage("noSignature".equals(mode) ? KeyUsage.keyEncipherment : KeyUsage.digitalSignature));
            var leaf = converter.getCertificate(builder.build(signer));
            serverTls.setCertChainDirect(issuer == null ? new X509Certificate[] { leaf } : new X509Certificate[] { leaf, issuer });
            var roots = KeyStore.getInstance("PKCS12");
            roots.load(null, null);
            roots.setCertificateEntry("kwik", issuer == null ? leaf : issuer);
            var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(roots);
            settings.getSslConfig().setTrustManagers(trust.getTrustManagers());
        }
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            var trace = new CloseCodeTrace();
            var peer = KwikEndpoints.serverBuilder(socket, version, trace, serverTls).build();
            try {
                peer.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
                });
                peer.start();
                var initialized = new AtomicBoolean();
                var attempt = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), settings);
                var failure = assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
                var rejected = assertInstanceOf(CertificateException.class, failure.getCause());
                switch (mode) {
                    case "trust" -> {
                        assertEquals(1, calls.get());
                        assertEquals("application rejected server", rejected.getMessage());
                    }
                    case "expired" -> assertInstanceOf(java.security.cert.CertificateExpiredException.class, rejected);
                    case "future" -> assertInstanceOf(java.security.cert.CertificateNotYetValidException.class, rejected);
                    case "noSignature" -> assertTrue(rejected.getMessage().contains("digital signatures"));
                    case "noSan" -> assertTrue(rejected.getMessage().contains("peer identity"));
                    case "clientOnly" -> assertTrue(rejected.getMessage().contains("Extended key usage"), rejected::toString);
                    default -> throw new IllegalArgumentException(mode);
                }
                if (mode.equals("expired") || mode.equals("future")) {
                    assertEquals(301L, trace.code.get(4, TimeUnit.SECONDS));
                }
                assertFalse(initialized.get());
            } finally {
                KwikEndpoints.closeTestServer(peer);
            }
        } finally {
            manager.shutdown();
        }
    }
}
