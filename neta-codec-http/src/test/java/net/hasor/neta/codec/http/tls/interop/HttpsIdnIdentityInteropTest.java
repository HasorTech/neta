/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.*;
import javax.security.auth.x500.X500Principal;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2GoawayEvent;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslUtils;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2ServerConnectionFactory;
import org.eclipse.jetty.io.ssl.SslHandshakeListener;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@Tag("tls-without-icu")
@ParameterizedClass(name = "h2={0},tls={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpsIdnIdentityInteropTest {
    @BeforeAll
    public static void verifyOptionalDependencyProfile() {
        boolean available = HttpsIdnIdentityInteropTest.class.getClassLoader().getResource("com/ibm/icu/text/IDNA.class") != null;
        assertEquals(!Boolean.getBoolean("neta.test.withoutIcu"), available);
    }

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, "TLSv1.2" }, new Object[] { false, "TLSv1.3" }, new Object[] { true, "TLSv1.2" }, new Object[] { true, "TLSv1.3" });
    }

    private final boolean h2;
    private final String  version;

    public HttpsIdnIdentityInteropTest(boolean h2, String version) {
        this.h2 = h2;
        this.version = version;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sharpSReferenceRejectsTheSsCertificate() throws Exception {
        check("fass.example", "fa\u00df.example", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sharpSReferenceAcceptsItsOwnCertificate() throws Exception {
        check("xn--fa-hia.example", "fa\u00df.example", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void finalSigmaReferenceRejectsTheOrdinarySigmaCertificate() throws Exception {
        check("xn--4xa.example", "\u03c2.example", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void finalSigmaReferenceAcceptsItsOwnCertificate() throws Exception {
        check("xn--3xa.example", "\u03c2.example", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitSharpSALabelAcceptsItsOwnCertificate() throws Exception {
        check("xn--fa-hia.example", "xn--fa-hia.example", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitSharpSALabelRejectsTheSsCertificate() throws Exception {
        check("fass.example", "xn--fa-hia.example", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitFinalSigmaALabelAcceptsItsOwnCertificate() throws Exception {
        check("xn--3xa.example", "xn--3xa.example", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitFinalSigmaALabelRejectsTheOrdinarySigmaCertificate() throws Exception {
        check("xn--4xa.example", "xn--3xa.example", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitUnicodeSniUsesModernSharpSName() throws Exception {
        check("xn--fa-hia.example", "xn--fa-hia.example", true, "fa\u00df.example");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitUnicodeSniUsesModernFinalSigmaName() throws Exception {
        check("xn--3xa.example", "xn--3xa.example", true, "\u03c2.example");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void wildcardAcceptsExactlyOneDnsLabel() throws Exception {
        check("*.example", "www.example", true, null, "www.example");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void wildcardAcceptsAnALabelWithoutUnicodeConversion() throws Exception {
        check("*.example", "xn--bcher-kva.example", true, null, "xn--bcher-kva.example");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void wildcardDoesNotMatchMultipleDnsLabels() throws Exception {
        check("*.example", "a.b.example", false, null, "a.b.example");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void wildcardDoesNotMatchTheBareSuffix() throws Exception {
        check("*.example", "example", false, null, "example");
    }

    private void check(String presented, String reference, boolean accepted) throws Exception {
        check(presented, reference, accepted, null);
    }

    private void check(String presented, String reference, boolean accepted, String sni) throws Exception {
        check(presented, reference, accepted, sni, presented);
    }

    private void check(String presented, String reference, boolean accepted, String sni, String authority) throws Exception {
        try (Peer peer = new Peer(presented)) {
            NetConfig config = new NetConfig();
            config.setIoThreads(1);
            config.setTaskThreads(2);
            NetManager manager = new NetManager(config);
            CompletableFuture<String> result = new CompletableFuture<>();

            try {
                SslConfig ssl = new SslConfig();
                ssl.setSslContext(peer.clientContext);
                ssl.setProtocols(new String[] { version });
                ssl.setAppProtocol(new String[] { h2 ? "h2" : "http/1.1" });
                ssl.setPeerHost(reference);
                ssl.setSniHostName(sni);
                ssl.setEndpointAlgorithm("HTTPS");
                try {
                    manager.connectSync(new InetSocketAddress("127.0.0.1", peer.connector.getLocalPort()), stack -> {
                        stack.getChannel().subscribe(payload -> payload.getError() != null, SubscribeMode.SYNC, payload -> result.completeExceptionally(payload.getError()));
                        ProtoConfig limits = new ProtoConfig();
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                        stack.addLast("ssl", limits, new SslDuplex(ssl));
                        if (h2) {
                            stack.addLast("frames", limits, new Http2FrameDuplex(false));
                            stack.addLast("objects", limits, new Http2ObjectDuplex(false));
                        } else {
                            stack.addLast("http", limits, new HttpClientDuplex());
                        }
                        stack.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
                        stack.addLastDecoder("application", limits, new ProtoHandler<FullHttpResponse, Object>() {
                            @Override
                            public void onActive(ProtoContext context) {
                                FullHttpRequest request = new DefaultFullHttpRequest(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, HttpMethod.GET, "/");
                                request.scheme("https");
                                if (h2) {
                                    request.streamId(1);
                                }
                                // TLS authenticates the explicit peerHost, independently of HTTP authority.
                                request.addHeader(HttpHeaderNames.HOST, authority);
                                context.sendData(request).onFailed(done -> result.completeExceptionally(done.getCause()));
                            }

                            @Override
                            public boolean onEvent(ProtoContext context, SoEvent event) {
                                if (event.getData() instanceof Http2GoawayEvent && ((Http2GoawayEvent) event.getData()).errorCode() != 0 || event.getData() instanceof Http2ResetEvent) {
                                    result.completeExceptionally(new AssertionError("HTTP/2 rejection: " + event.getData()));
                                }
                                return true;
                            }

                            @Override
                            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                                while (src.hasMore()) {
                                    FullHttpResponse response = src.takeMessage();
                                    try {
                                        result.complete(response.status().code() + ":" + new String(response.content().asByteArray(), StandardCharsets.US_ASCII));
                                    } finally {
                                        response.release();
                                    }
                                }
                                return ProtoStatus.Next;
                            }
                        });
                    }, TcpProvider.newConfig());
                } catch (Exception failure) {
                    result.completeExceptionally(failure);
                }
                if (accepted) {
                    assertEquals("200:verified", result.get(5, TimeUnit.SECONDS));
                    assertEquals(1, peer.requests.get());
                    assertEquals(version + ":" + (h2 ? "h2" : "http/1.1"), peer.negotiated.get(5, TimeUnit.SECONDS));
                    assertEquals(authority, peer.sni.get(5, TimeUnit.SECONDS));
                } else {
                    try {
                        String response = result.get(5, TimeUnit.SECONDS);
                        fail("accepted a different DNS identity: " + reference + " vs " + presented + ", " + response + ", requests=" + peer.requests.get());
                    } catch (ExecutionException expected) {
                        Throwable cause = expected;
                        while (cause != null && !(cause instanceof SSLHandshakeException))
                            cause = cause.getCause();
                        assertNotNull(cause, "not a TLS identity rejection: " + expected);
                    }
                    assertEquals(0, peer.requests.get(), "unverified identity reached HTTP");
                }
            } finally {
                manager.shutdown();
            }
        }
    }

    private final class Peer implements AutoCloseable {
        private final Server                    server     = new Server(new org.eclipse.jetty.util.thread.QueuedThreadPool(12));
        private final ServerConnector           connector;
        private final SSLContext                clientContext;
        private final AtomicInteger             requests   = new AtomicInteger();
        private final CompletableFuture<String> negotiated = new CompletableFuture<>();
        private final CompletableFuture<String> sni        = new CompletableFuture<>();

        private Peer(String presented) throws Exception {
            PrivateKey key;
            X509Certificate original;
            try (InputStream pem = getClass().getResourceAsStream("/ssl/interop-localhost.key"); InputStream cert = getClass().getResourceAsStream("/ssl/interop-localhost.crt")) {
                key = SslUtils.toPrivateKey(pem, null);
                original = SslUtils.toX509Certificates(cert)[0];
            }
            X500Principal subject = new X500Principal("CN=identity.invalid");
            JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(subject, BigInteger.ONE, Date.from(Instant.parse("2020-01-01T00:00:00Z")), Date.from(Instant.parse("2040-01-01T00:00:00Z")), subject, original.getPublicKey());
            builder.addExtension(Extension.subjectAlternativeName, false, new GeneralNames(new GeneralName(GeneralName.dNSName, presented)));
            byte[] encoded = builder.build(new JcaContentSignerBuilder("SHA256withRSA").build(key)).getEncoded();
            X509Certificate certificate = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(new ByteArrayInputStream(encoded));
            assertEquals(List.of(List.of(2, presented)), List.copyOf(certificate.getSubjectAlternativeNames()));

            char[] password = "test-only".toCharArray();
            KeyStore keys = KeyStore.getInstance("PKCS12");
            keys.load(null, password);
            keys.setKeyEntry("identity", key, password, new X509Certificate[] { certificate });
            KeyManagerFactory km = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            km.init(keys, password);

            KeyStore trusted = KeyStore.getInstance("PKCS12");
            trusted.load(null, null);
            trusted.setCertificateEntry("identity", certificate);
            TrustManagerFactory tm = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tm.init(trusted);

            SSLContext serverContext = SSLContext.getInstance("TLS");
            serverContext.init(km.getKeyManagers(), null, null);
            clientContext = SSLContext.getInstance("TLS");
            clientContext.init(null, tm.getTrustManagers(), null);

            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(serverContext);
            ssl.setIncludeProtocols(version);
            ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory(h2 ? "h2" : "http/1.1");
            SslConnectionFactory encrypted = new SslConnectionFactory(ssl, alpn.getProtocol());
            encrypted.addBean(new SslHandshakeListener() {
                @Override
                public void handshakeSucceeded(Event event) {
                    negotiated.complete(event.getSSLEngine().getSession().getProtocol() + ":" + event.getSSLEngine().getApplicationProtocol());
                    ExtendedSSLSession session = (ExtendedSSLSession) event.getSSLEngine().getSession();
                    sni.complete(((SNIHostName) session.getRequestedServerNames().get(0)).getAsciiName());
                }
            });

            HttpConfiguration http = new HttpConfiguration();
            connector = new ServerConnector(server, 1, 1, encrypted, alpn, h2 ? new HTTP2ServerConnectionFactory(http) : new HttpConnectionFactory(http));
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            server.addConnector(connector);
            server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws java.io.IOException {
                    requests.incrementAndGet();
                    response.setStatus(200);
                    response.setContentLength(8);
                    response.getOutputStream().write("verified".getBytes(StandardCharsets.US_ASCII));
                    base.setHandled(true);
                }
            });

            try {
                server.start();
            } catch (Exception | Error failure) {
                server.stop();
                throw failure;
            }
        }

        @Override
        public void close() throws Exception {
            server.stop();
        }
    }
}
