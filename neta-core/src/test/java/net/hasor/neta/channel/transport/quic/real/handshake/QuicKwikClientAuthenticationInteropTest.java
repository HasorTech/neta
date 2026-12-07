/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.net.ssl.TrustManagerFactory;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.ticket.KwikServerTicketTrace;
import net.hasor.neta.channel.transport.quic.real.ticket.KwikTicketExchange;
import net.hasor.neta.codec.ssl.SslClientAuth;
import net.hasor.neta.codec.ssl.SslUtils;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.agent15.TlsConstants.SignatureScheme;
import tech.kwik.agent15.extension.CertificateAuthoritiesExtension;
import tech.kwik.agent15.handshake.CertificateMessage;
import tech.kwik.agent15.handshake.CertificateRequestMessage;
import tech.kwik.agent15.handshake.FinishedMessage;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static net.hasor.neta.channel.transport.quic.real.handshake.KwikTlsCertificates.*;
import static net.hasor.neta.channel.transport.quic.real.handshake.KwikTlsExchange.*;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikClientAuthenticationInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,true,omit,266", "V2,true,omit,266", "V1,false,omit,266", "V2,false,omit,266", "V1,true,duplicate,266", "V2,true,duplicate,266", "V1,false,duplicate,266", "V2,false,duplicate,266", "V1,true,signature,307", "V2,false,signature,307", "V2,true,emptySignature,307", "V1,false,emptySignature,307", "V1,true,scheme,303", "V2,false,scheme,303", "V1,true,mismatch,307", "V2,false,mismatch,307", "V2,true,short,306", "V1,false,short,306", "V1,true,emptyCertificate,372", "V2,false,emptyCertificate,306", "V1,true,optionalEmpty,266", "V2,true,optionalEmpty,266", "V2,true,context,303",
            "V1,false,context,303", "V1,true,truncatedContext,306", "V2,false,truncatedContext,306", "V1,true,status,366", "V2,false,status,366", "V2,true,alpn,303", "V1,false,alpn,303", "V1,true,truncatedExtension,306", "V2,false,truncatedExtension,306", "V1,false,status2,303", "V2,false,status2,303", "V1,true,padding,303", "V2,true,padding,303", "V1,false,padding,303", "V2,false,padding,303", "V1,true,auth,303", "V2,true,auth,303", "V1,false,auth,303", "V2,false,auth,303" })
    void rejectsInvalidAuthenticationFlight(QuicVersion version, boolean netaServer, String mode, long alert) throws Exception {
        var settings = KwikEndpoints.config(version, netaServer);
        var trace = new CloseCodeTrace();
        var altered = new AtomicBoolean();
        var initialized = new AtomicBoolean();
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            if (netaServer) {
                var tls = clientAuth(settings.getSslConfig(), mode.equals("optionalEmpty") ? SslClientAuth.OPTIONAL : SslClientAuth.REQUIRE);
                var roots = KeyStore.getInstance("PKCS12");
                roots.load(null, null);
                roots.setCertificateEntry("issuer", selectionCa);
                var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trust.init(roots);
                tls.setTrustManagers(trust.getTrustManagers());
                settings.setSslConfig(tls);
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> initialized.set(true), settings);
                var peer = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).clientCertificate(selectionCertificates.get("client")).clientCertificateKey(tls.getPrivateKeyDirect()).build();
                try {
                    KwikAuthenticationFlight.install((QuicConnectionImpl) peer, version, true, mode, altered);
                    try {
                        peer.connect();
                    } catch (java.net.ConnectException ignored) {
                        // A transport close can arrive before connect returns.
                    }
                    assertEquals(alert, trace.code.get(4, TimeUnit.SECONDS));
                } finally {
                    peer.close();
                }
            } else {
                var serverTls = QuicTlsTestSupport.serverConfig();
                serverTls.setPrivateKeyDirect(ecKey);
                serverTls.setCertChainDirect(new X509Certificate[] { ecCertificate });
                var roots = KeyStore.getInstance("PKCS12");
                roots.load(null, null);
                roots.setCertificateEntry("kwik", ecCertificate);
                var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trust.init(roots);
                settings.getSslConfig().setTrustManagers(trust.getTrustManagers());
                var peer = KwikTransportPeer.open(socket, version, (handler, params) -> KwikAuthenticationFlight.install((QuicConnectionImpl) handler, version, false, mode, altered), trace, serverTls);
                try {
                    peer.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
                    });
                    peer.start();
                    var attempt = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), settings);
                    var failure = assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
                    assertInstanceOf(javax.net.ssl.SSLHandshakeException.class, failure.getCause());
                    assertEquals(alert, trace.code.get(4, TimeUnit.SECONDS));
                } finally {
                    KwikEndpoints.closeTestServer(peer);
                }
            }
            assertTrue(altered.get());
            assertFalse(initialized.get());
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,REQUIRE,false", "V2,REQUIRE,false", "V1,OPTIONAL,false", "V2,OPTIONAL,false", "V1,REQUIRE,true", "V2,REQUIRE,true", "V1,OPTIONAL,true" })
    void serverRetainsAuthenticatedClientIdentityOnResumption(QuicVersion version, SslClientAuth policy, boolean changeIdentity) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, true);
        var tls = clientAuth(settings.getSslConfig(), policy);
        var trusted = KeyStore.getInstance("PKCS12");
        trusted.load(null, null);
        trusted.setCertificateEntry("issuer", selectionCa);
        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(trusted);
        tls.setTrustManagers(trust.getTrustManagers());
        settings.setSslConfig(tls);
        var accepted = new java.util.concurrent.LinkedBlockingQueue<QuicChannel>();
        var wire = new ClientAuthTimeline();
        QuicTlsTestSupport.traceHandshake(settings, wire::neta);
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoInNeta(), settings);
            KwikEndpoints.onConnection(listener, channel -> {
                wire.record(((InetSocketAddress) channel.getRemoteAddr()).getPort(), "Neta onAccept");
                accepted.add(channel);
            });
            tech.kwik.core.QuicSessionTicket ticket = null;
            for (int i = 0; i < 2; i++) {
                boolean changed = i == 1 && changeIdentity;
                boolean resume = i == 1 && !changeIdentity;
                var leaf = selectionCertificates.get(changed ? "otherClient" : "client");
                try (var socket = wire.open()) {
                    int port = socket.getLocalPort();
                    wire.record(port, "connection " + (i + 1) + " resumed=" + resume + " expected leaf=" + leaf.getSubjectX500Principal());
                    var flight = new KwikHandshakeFlightTrace();
                    var trace = wire.kwik(port, flight);
                    var builder = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).socketFactory(dst -> socket).clientCertificate(leaf).clientCertificateKey(changed ? ecKey : tls.getPrivateKeyDirect());
                    if (resume)
                        builder.sessionTicket(ticket);
                    var peer = builder.build();
                    try {
                        var handshake = handshakeStream(peer);
                        peer.connect();
                        wire.record(port, "Kwik connect returned");
                        var channel = accepted.poll(3, TimeUnit.SECONDS);
                        var messages = channel == null ? flight.messages() : flight.awaitFinished();
                        var messageTypes = messages.stream().map(message -> message.getClass().getSimpleName()).toList();
                        wire.record(port, "Kwik sent " + messageTypes + ", certificate=" + messages.stream().filter(CertificateMessage.class::isInstance).map(CertificateMessage.class::cast).flatMap(certificate -> certificate.getCertificateChain().stream()).map(X509Certificate::getSubjectX500Principal).toList());
                        assertNotNull(channel, "onAccept timed out for connection " + (i + 1) + " from UDP port " + port + ", resumed=" + resume + ", client TLS messages=" + messageTypes);
                        assertEquals(peer.getLocalAddress().getPort(), ((InetSocketAddress) channel.getRemoteAddr()).getPort());
                        assertTrue(messages.stream().anyMatch(FinishedMessage.class::isInstance));
                        if (!resume) {
                            var certificate = messages.stream().filter(CertificateMessage.class::isInstance).map(CertificateMessage.class::cast).findFirst().orElseThrow();
                            assertEquals(List.of(leaf), certificate.getCertificateChain());
                        }
                        assertEquals(leaf, channel.getSslContext().getPeerCertificates()[0]);
                        assertEquals(tls.getCertChainDirect()[0], channel.getSslContext().getLocalCertificates()[0]);
                        assertEquals(!resume, handshake.getTlsMessages().stream().anyMatch(CertificateRequestMessage.class::isInstance));
                        trace.verify(version, version, resume, resume, new byte[0]);
                        var stream = peer.createStream(true);
                        stream.getOutputStream().write(ECHO);
                        stream.getOutputStream().close();
                        assertArrayEquals(ECHO, stream.getInputStream().readAllBytes());
                        if (i == 0)
                            ticket = KwikTicketExchange.awaitTicket(peer);
                    } catch (Exception | AssertionError failure) {
                        System.err.print(wire.render(port));
                        throw failure;
                    } finally {
                        peer.close();
                    }
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,present", "V2,present", "V1,optionalAbsent", "V2,optionalAbsent", "V1,absent", "V2,absent", "V1,wrongUsage", "V2,wrongUsage", "V1,untrusted", "V2,untrusted" })
    void serverClientAuthenticationOnWire(QuicVersion version, String scenario) throws Exception {
        serverClientAuthenticationOnWire(version, scenario, false);
    }

    @ParameterizedTest
    @CsvSource({ "V1,present", "V2,present", "V1,absent", "V2,absent" })
    void postHandshakeAuthOfferStillRequiresIdentityDuringHandshake(QuicVersion version, String identity) throws Exception {
        serverClientAuthenticationOnWire(version, identity, true);
    }

    private void serverClientAuthenticationOnWire(QuicVersion version, String scenario, boolean postHandshakeAuth) throws Exception {
        var settings = KwikEndpoints.config(version, true);
        boolean optional = scenario.equals("optionalAbsent");
        var tls = clientAuth(settings.getSslConfig(), optional ? SslClientAuth.OPTIONAL : SslClientAuth.REQUIRE);
        var roots = KeyStore.getInstance("PKCS12");
        roots.load(null, null);
        var anchor = scenario.equals("untrusted") ? tls.getCertChainDirect()[0] : selectionCa;
        roots.setCertificateEntry("client", anchor);
        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(roots);
        tls.setTrustManagers(trust.getTrustManagers());
        settings.setSslConfig(tls);
        var initialized = new CompletableFuture<QuicChannel>();
        var trace = new CloseCodeTrace();
        var manager = new NetManager();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echoInNeta(), settings);
            KwikEndpoints.onConnection(listener, initialized::complete);
            var builder = KwikEndpoints.client(listener.getListenPort(), version).logger(trace);
            var identity = selectionCertificates.get(scenario.equals("wrongUsage") ? "rsa256" : "client");
            if (!optional && !scenario.equals("absent") && !scenario.equals("untrusted")) {
                builder.clientCertificate(identity).clientCertificateKey(tls.getPrivateKeyDirect());
            }
            var peer = builder.build();
            if (postHandshakeAuth) {
                KwikTransportPeer.addClientExtension(peer, 49, new byte[0]);
            }
            if (scenario.equals("untrusted")) {
                KwikTransportPeer.useClientIdentity(peer, identity, tls.getPrivateKeyDirect());
            }
            try {
                var handshake = handshakeStream(peer);
                if (!optional && !scenario.equals("present")) {
                    try {
                        peer.connect();
                    } catch (java.net.ConnectException ignored) {
                    }
                    assertEquals(scenario.equals("absent") ? 0x174L : 0x12aL, trace.code.get(4, TimeUnit.SECONDS));
                    assertFalse(initialized.isDone());
                    return;
                }
                peer.connect();
                var request = handshake.getTlsMessages().stream().filter(CertificateRequestMessage.class::isInstance).map(CertificateRequestMessage.class::cast).findFirst().orElseThrow();
                var authorities = request.getExtensions().stream().filter(CertificateAuthoritiesExtension.class::isInstance).map(CertificateAuthoritiesExtension.class::cast).findFirst().orElseThrow();
                assertEquals(List.of(anchor.getSubjectX500Principal()), authorities.getAuthorities());
                var messages = trace.awaitFinished();
                var certificate = messages.stream().filter(CertificateMessage.class::isInstance).map(CertificateMessage.class::cast).findFirst().orElseThrow();
                var channel = initialized.get(4, TimeUnit.SECONDS);
                if (optional) {
                    assertTrue(certificate.getCertificateChain().isEmpty());
                    assertThrows(javax.net.ssl.SSLPeerUnverifiedException.class, channel.getSslContext()::getPeerCertificates);
                } else {
                    assertEquals(List.of(identity), certificate.getCertificateChain());
                    assertEquals(identity, channel.getSslContext().getPeerCertificates()[0]);
                    assertEquals(SignatureScheme.rsa_pss_rsae_sha256, certificateVerify(messages));
                }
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

    @ParameterizedTest
    @CsvSource({ "V1,futureClient", "V2,futureClient", "V1,expiredClient", "V2,expiredClient", "V1,legacy", "V2,legacy" })
    void clientOmitsUnusableIdentity(QuicVersion version, String scenario) throws Exception {
        var settings = KwikEndpoints.config(version, false);
        var tls = settings.getSslConfig();
        if (scenario.equals("legacy")) {
            try (var cert = getClass().getResourceAsStream("/ssl/ca/client.crt"); var key = getClass().getResourceAsStream("/ssl/ca/client.pem")) {
                tls.setCertChainDirect(SslUtils.toX509Certificates(cert));
                assertEquals(1, tls.getCertChainDirect()[0].getVersion());
                tls.setPrivateKeyDirect(SslUtils.toPrivateKey(key, null));
            }
        } else {
            var identity = selectionCertificates.get(scenario);
            assertThrows(CertificateException.class, identity::checkValidity);
            tls.setCertChainDirect(new X509Certificate[] { identity });
            tls.setPrivateKeyDirect(QuicTlsTestSupport.serverConfig().getPrivateKeyDirect());
        }
        verifyOptionalIdentity(settings, version, new KwikOptionalClientIdentity(null));
    }

    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    void clientRetainsAuthenticatedIdentityOnResumption(QuicVersion version, boolean changeIdentity) throws Exception {
        var settings = KwikEndpoints.config(version, false);
        var manager = new NetManager();
        var trace = new KwikServerTicketTrace();
        var leaf = new java.util.concurrent.atomic.AtomicReference<>(selectionCertificates.get("client"));
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikTransportPeer.requestClientIdentityOnFullHandshake(socket, version, leaf::get, trace)) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                public void acceptPeerInitiatedStream(QuicStream stream) {
                    try {
                        stream.getOutputStream().write(stream.getInputStream().readAllBytes());
                        stream.getOutputStream().close();
                    } catch (IOException failure) {
                        trace.failEcho(failure);
                    }
                }
            });
            server.start();
            QuicChannel first = null;
            for (int i = 0; i < 2; i++) {
                boolean changed = i == 1 && changeIdentity;
                if (changed) {
                    leaf.set(selectionCertificates.get("otherClient"));
                }
                if (i == 0 || changed) {
                    settings.getSslConfig().setCertChainDirect(new X509Certificate[] { leaf.get() });
                    settings.getSslConfig().setPrivateKeyDirect(changed ? ecKey : QuicTlsTestSupport.serverConfig().getPrivateKeyDirect());
                }
                var echoed = new CompletableFuture<byte[]>();
                var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> readSingleStream((QuicChannel) ctx.getChannel(), (stream, bytes) -> echoed.complete(bytes)), settings).get(5, TimeUnit.SECONDS);
                assertEquals(leaf.get(), channel.getSslContext().getLocalCertificates()[0]);
                assertEquals(QuicTlsTestSupport.certificate()[0], channel.getSslContext().getPeerCertificates()[0]);
                var request = (i == 0 ? "first-mtls" : "second-mtls").getBytes(StandardCharsets.US_ASCII);
                channel.sendData(QuicMessage.of(channel.allocateBidiStreamId(), ByteBuf.wrap(request), true)).get(3, TimeUnit.SECONDS);
                assertArrayEquals(request, echoed.get(3, TimeUnit.SECONDS));
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                boolean resume = i == 1 && !changeIdentity;
                trace.verify(resume, resume, false);
                if (i == 0) {
                    trace.awaitIssuedTicketAck();
                    assertTrue(QuicTlsTestSupport.clientTicketCount(settings, socket.getLocalPort()) > 0);
                    first = channel;
                    trace.reset();
                } else {
                    assertNotNull(first);
                    assertEquals(selectionCertificates.get("client"), first.getSslContext().getLocalCertificates()[0]);
                    assertEquals(QuicTlsTestSupport.certificate()[0], first.getSslContext().getPeerCertificates()[0]);
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,absent", "V2,absent", "V1,rsa", "V2,rsa", "V1,ecdsa", "V2,ecdsa" })
    void inHandshakeClientCertificate(QuicVersion version, String mode) throws Exception {
        var settings = KwikEndpoints.config(version, false);
        X509Certificate leaf = null;
        if (!mode.equals("absent")) {
            boolean ec = mode.equals("ecdsa");
            leaf = ec ? ecClientLeaf : selectionCertificates.get("client");
            assertNotEquals(leaf.getSubjectX500Principal(), leaf.getIssuerX500Principal());
            settings.getSslConfig().setCertChainDirect(new X509Certificate[] { leaf });
            settings.getSslConfig().setPrivateKeyDirect(ec ? ecKey : QuicTlsTestSupport.serverConfig().getPrivateKeyDirect());
        }
        verifyOptionalIdentity(settings, version, new KwikOptionalClientIdentity(leaf));
    }

    @ParameterizedTest
    @CsvSource({ "V1,match", "V2,match", "V1,unknown", "V2,unknown", "V1,wrong-ku", "V2,wrong-ku", "V1,wrong-eku", "V2,wrong-eku", "V1,wrong-ca", "V2,wrong-ca", "V1,wrong-scheme", "V2,wrong-scheme", "V1,presence", "V2,presence", "V1,ocsp", "V2,ocsp", "V1,unknown-extension", "V2,unknown-extension" })
    void clientSelectsRequestedCertificateFromSharedKeyStore(QuicVersion version, String mode) throws Exception {
        var settings = KwikEndpoints.config(version, false);
        var credential = selectionCertificates.get("client");
        var store = KeyStore.getInstance("JKS");
        store.load(null, null);
        char[] password = "test-password".toCharArray();
        store.setKeyEntry("client", QuicTlsTestSupport.serverConfig().getPrivateKeyDirect(), password, new X509Certificate[] { credential });
        settings.getSslConfig().setKeyStore(store);
        settings.getSslConfig().setKeyPassword(String.valueOf(password));
        verifyOptionalIdentity(settings, version, new KwikOptionalClientIdentity(mode.startsWith("wrong-") ? null : credential, KwikCertificateRequests.filtered(credential, mode)));
    }

    @ParameterizedTest
    @CsvSource({ "V1,noncanonical-ku,306", "V2,noncanonical-ku,306", "V1,ocsp-v2,303", "V2,ocsp-v2,303", "V1,padding,303", "V2,padding,303" })
    void rejectsInvalidCertificateRequestFilter(QuicVersion version, String mode, long code) throws Exception {
        rejectCertificateRequest(version, KwikCertificateRequests.filtered(selectionCertificates.get("client"), mode), code);
    }

    @ParameterizedTest
    @CsvSource({ "V1,false,303", "V2,false,303", "V1,true,306", "V2,true,306" })
    void certificateRequestContextIsChecked(QuicVersion version, boolean truncated, long code) throws Exception {
        rejectCertificateRequest(version, KwikCertificateRequests.invalidContext(truncated), code);
    }

    private void rejectCertificateRequest(QuicVersion version, CertificateRequestMessage request, long code) throws Exception {
        var manager = new NetManager();
        var trace = new CloseCodeTrace();
        var initialized = new AtomicBoolean();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            var server = KwikTransportPeer.sendInvalidCertificateRequest(socket, version, request, trace);
            try {
                server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
                });
                server.start();
                var attempt = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), KwikEndpoints.config(version, false));
                var failure = assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS));
                assertInstanceOf(javax.net.ssl.SSLHandshakeException.class, failure.getCause());
                assertEquals(code, trace.code.get(4, TimeUnit.SECONDS));
                assertFalse(initialized.get());
            } finally {
                KwikEndpoints.closeTestServer(server);
            }
        } finally {
            manager.shutdown();
        }
    }

    private void verifyOptionalIdentity(QuicSoConfig settings, QuicVersion version, KwikOptionalClientIdentity identity) throws Exception {
        var echoed = new CompletableFuture<byte[]>();
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikTransportPeer.requestOptionalIdentity(socket, version, identity, new NullLogger())) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                public void acceptPeerInitiatedStream(QuicStream stream) {
                    try {
                        stream.getOutputStream().write(stream.getInputStream().readAllBytes());
                        stream.getOutputStream().close();
                    } catch (IOException failure) {
                        echoed.completeExceptionally(failure);
                    }
                }
            });
            server.start();
            var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> readSingleStream((QuicChannel) ctx.getChannel(), (stream, bytes) -> echoed.complete(bytes)), settings).get(5, TimeUnit.SECONDS);
            identity.awaitFinished();
            assertEquals("TLSv1.3", channel.getSslContext().getProtocol());
            assertEquals(KwikEndpoints.ALPN, channel.getSslContext().getApplicationProtocol());
            channel.sendData(QuicMessage.of(channel.allocateBidiStreamId(), ByteBuf.wrap(ECHO), true)).get(3, TimeUnit.SECONDS);
            assertArrayEquals(ECHO, echoed.get(3, TimeUnit.SECONDS));
            channel.ping(3000).get(4, TimeUnit.SECONDS);
        } finally {
            manager.shutdown();
        }
    }
}
