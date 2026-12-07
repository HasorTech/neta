/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.ticket.KwikTicketExchange;
import net.hasor.neta.channel.transport.quic.real.ticket.KwikTicketTrace;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslUtils;
import org.bouncycastle.util.io.pem.PemObject;
import org.bouncycastle.util.io.pem.PemWriter;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static net.hasor.neta.channel.transport.quic.real.handshake.KwikTlsCertificates.*;
import static net.hasor.neta.channel.transport.quic.real.handshake.KwikTlsExchange.*;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikTlsConfigurationInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void clientReauthenticatesAfterSslConfigurationChanges(QuicVersion version, boolean changeTrust) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false);
        var trace = new KwikTicketTrace(false);
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var peer = KwikEndpoints.server(socket, version, trace)) {
            var accepted = new AtomicInteger();
            peer.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, connection) -> {
                accepted.incrementAndGet();
                return new ApplicationProtocolConnection() {
                };
            });
            peer.start();
            var address = socket.getLocalSocketAddress();
            var first = (QuicChannel) manager.connectAsync(address, ctx -> {
            }, settings).get(5, TimeUnit.SECONDS);
            first.ping(2000).get(3, TimeUnit.SECONDS);
            trace.verify(version, version, false, false, new byte[0]);
            KwikTicketExchange.awaitClientTicket(settings, socket.getLocalPort());
            first.close().get(3, TimeUnit.SECONDS);
            trace.clear();
            if (changeTrust) {
                var empty = KeyStore.getInstance(KeyStore.getDefaultType());
                empty.load(null, null);
                var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trust.init(empty);
                settings.getSslConfig().setTrustManagers(trust.getTrustManagers());
                var failure = assertThrows(ExecutionException.class, () -> manager.connectAsync(address, ctx -> {
                }, settings).get(5, TimeUnit.SECONDS));
                Throwable cause = failure;
                while (cause.getCause() != null)
                    cause = cause.getCause();
                assertInstanceOf(java.security.InvalidAlgorithmParameterException.class, cause);
                assertEquals(1, accepted.get());
                return;
            } else {
                settings.getSslConfig().setCertChainDirect(new X509Certificate[] { selectionCertificates.get("clientOnly") });
                settings.getSslConfig().setPrivateKeyDirect(QuicTlsTestSupport.serverConfig().getPrivateKeyDirect());
                var second = (QuicChannel) manager.connectAsync(address, ctx -> {
                }, settings).get(5, TimeUnit.SECONDS);
                second.ping(2000).get(3, TimeUnit.SECONDS);
                second.close().get(3, TimeUnit.SECONDS);
            }
            trace.verify(version, version, false, false, new byte[0]);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void rejectsPrebuiltSslContext(QuicVersion version, boolean netaServer) throws Exception {
        var settings = KwikEndpoints.config(version, netaServer);
        var supplied = SSLContext.getInstance("TLS");
        supplied.init(null, new TrustManager[0], null);
        settings.getSslConfig().setSslContext(supplied);
        var manager = new NetManager();
        try {
            if (netaServer) {
                var failure = assertThrows(IOException.class, () -> manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                }, settings));
                assertTrue(failure.getMessage().contains("SSLContext"), failure::toString);
            } else {
                try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var peer = KwikEndpoints.server(socket, version)) {
                    var accepted = new AtomicBoolean();
                    peer.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, connection) -> {
                        accepted.set(true);
                        return new ApplicationProtocolConnection() {
                        };
                    });
                    peer.start();
                    var failure = assertThrows(ExecutionException.class, () -> manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    }, settings).get(4, TimeUnit.SECONDS));
                    assertTrue(failure.getCause().getMessage().contains("SSLContext"), failure::toString);
                    assertFalse(accepted.get());
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,store", "V2,store", "V1,factory", "V2,factory", "V1,jks", "V2,jks", "V1,pem", "V2,pem", "V1,empty", "V2,empty", "V1,rsa", "V2,rsa", "V1,directRsa", "V2,directRsa", "V1,directEc", "V2,directEc" })
    void sharedServerCredentialSources(QuicVersion version, String source, @TempDir Path directory) throws Exception {
        var settings = KwikEndpoints.config(version, true);
        var tls = settings.getSslConfig();
        char[] password = "test-password".toCharArray();
        var store = KeyStore.getInstance("JKS");
        store.load(null, null);
        var rsa = tls.getCertChainDirect()[0];
        boolean empty = "empty".equals(source);
        boolean rsaOnly = "rsa".equals(source) || "directRsa".equals(source);
        boolean direct = source.startsWith("direct");
        var expected = rsaOnly ? rsa : ecCertificate;
        if (!empty && !direct) {
            store.setKeyEntry("rsa", tls.getPrivateKeyDirect(), password, tls.getCertChainDirect());
            if (!rsaOnly) {
                store.setKeyEntry("ec", ecKey, password, new X509Certificate[] { ecCertificate });
            }
        }
        if (!direct) {
            tls.setCertChainDirect(null);
            tls.setPrivateKeyDirect(null);
            tls.setKeyPassword(String.valueOf(password));
        }
        switch (source) {
            case "store", "rsa" -> tls.setKeyStore(store);
            case "directRsa" -> {
            }
            case "directEc" -> {
                tls.setPrivateKeyDirect(ecKey);
                tls.setCertChainDirect(new X509Certificate[] { ecCertificate });
            }
            case "jks" -> {
                var file = directory.resolve("server.jks");
                try (var output = Files.newOutputStream(file)) {
                    store.store(output, password);
                }
                tls.setAuthType(SslAuthKeyType.JKS);
                tls.setJksResource(file.toUri().toString());
            }
            case "pem" -> {
                var cert = directory.resolve("server-cert.pem");
                var key = directory.resolve("server-key.pem");
                writePem(cert, "CERTIFICATE", ecCertificate.getEncoded());
                writePem(key, "PRIVATE KEY", ecKey.getEncoded());
                tls.setAuthType(SslAuthKeyType.PEM);
                tls.setPemCertChain(cert.toUri().toString());
                tls.setPemPrivate(key.toUri().toString());
                tls.setKeyPassword(null);
            }
            case "factory", "empty" -> {
                var factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                factory.init(store, password);
                tls.setKeyManagerFactory(factory);
            }
            default -> throw new IllegalArgumentException(source);
        }
        var connected = new CompletableFuture<QuicChannel>();
        var initialized = new AtomicBoolean();
        var manager = new NetManager();
        var trace = new CloseCodeTrace();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                initialized.set(true);
                echoInNeta().config(ctx);
            }, settings);
            KwikEndpoints.onConnection(listener, connected::complete);
            var peer = KwikEndpoints.client(listener.getListenPort(), version, expected).logger(trace).build();
            try {
                if (empty) {
                    assertThrows(IOException.class, peer::connect);
                    assertEquals(0x128L, trace.code.get(3, TimeUnit.SECONDS));
                    assertFalse(initialized.get());
                } else {
                    if (!direct && !rsaOnly) {
                        KwikTransportPeer.offerOnlyEcdsaSignature(peer);
                    }
                    var handshake = handshakeStream(peer);
                    peer.connect();
                    var channel = connected.get(5, TimeUnit.SECONDS);
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                    assertEquals(expected, peer.getServerCertificateChain().get(0));
                    assertEquals(signatureScheme(rsaOnly), certificateVerify(handshake.getTlsMessages()));
                    var stream = peer.createStream(true);
                    stream.getOutputStream().write(ECHO);
                    stream.getOutputStream().close();
                    assertArrayEquals(ECHO, stream.getInputStream().readAllBytes());
                    if (!direct) {
                        assertNull(tls.getCertChainDirect());
                        assertNull(tls.getPrivateKeyDirect());
                    }
                }
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void writePem(Path file, String type, byte[] data) throws IOException {
        try (var writer = new PemWriter(Files.newBufferedWriter(file))) {
            writer.writeObject(new PemObject(type, data));
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,store", "V2,store", "V1,factory", "V2,factory", "V1,newFactory", "V2,newFactory", "V1,otherRoot", "V2,otherRoot" })
    void sharedClientTrustSources(QuicVersion version, String source) throws Exception {
        var settings = KwikEndpoints.config(version, false);
        var tls = settings.getSslConfig();
        tls.setTrustManagers(null);
        KeyStore roots = KeyStore.getInstance(KeyStore.getDefaultType());
        roots.load(null, null);
        roots.setCertificateEntry("kwik-localhost", QuicTlsTestSupport.certificate()[0]);
        if ("store".equals(source)) {
            tls.setKeyStore(roots);
        } else {
            var factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            if ("factory".equals(source)) {
                factory.init(roots);
            } else {
                tls.setKeyStore(roots);
                if ("otherRoot".equals(source)) {
                    var other = KeyStore.getInstance(KeyStore.getDefaultType());
                    other.load(null, null);
                    try (var input = getClass().getResourceAsStream("/ssl/jks/public.crt")) {
                        assertNotNull(input);
                        other.setCertificateEntry("other", SslUtils.toX509Certificates(input)[0]);
                    }
                    factory.init(other);
                }
            }
            tls.setTrustManagerFactory(factory);
        }
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var peer = KwikEndpoints.server(socket, version)) {
            peer.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
            });
            peer.start();
            AtomicBoolean initialized = new AtomicBoolean();
            var connection = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> initialized.set(true), settings);
            if ("otherRoot".equals(source)) {
                var failure = assertThrows(ExecutionException.class, () -> connection.get(5, TimeUnit.SECONDS));
                assertInstanceOf(CertificateException.class, failure.getCause());
                assertFalse(initialized.get());
            } else {
                var channel = (QuicChannel) connection.get(5, TimeUnit.SECONDS);
                assertTrue(initialized.get());
                assertEquals(KwikEndpoints.ALPN, channel.getSslContext().getApplicationProtocol());
                channel.ping(2000).get(3, TimeUnit.SECONDS);
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,V1", "true,V1", "false,V2", "true,V2" })
    void reusingSettingsPreservesActiveTlsTransport(boolean netaServer, QuicVersion version) throws Exception {
        var settings = KwikEndpoints.config(version, netaServer);
        var ssl = settings.getSslConfig();
        var connected = new CompletableFuture<QuicChannel>();
        var manager = new NetManager();
        try {
            if (netaServer) {
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                }, settings);
                KwikEndpoints.onConnection(listener, connected::complete);
                settings.setSslConfig(null);
                var peer = KwikEndpoints.client(listener.getListenPort(), version).build();
                try {
                    peer.connect();
                    var channel = connected.get(5, TimeUnit.SECONDS);
                    assertSame(ssl, channel.getSslContext().getConfig());
                    assertEquals(KwikEndpoints.ALPN, channel.getSslContext().getApplicationProtocol());
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                } finally {
                    peer.close();
                }
            } else {
                try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var peer = KwikEndpoints.server(socket, version)) {
                    peer.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
                    });
                    peer.start();
                    var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    }, settings).get(5, TimeUnit.SECONDS);
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                    settings.setSslConfig(null);
                    assertSame(ssl, channel.getSslContext().getConfig());
                    assertEquals(KwikEndpoints.ALPN, channel.getSslContext().getApplicationProtocol());
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                }
            }
        } finally {
            manager.shutdown();
        }
    }
}
