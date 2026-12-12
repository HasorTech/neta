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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.TrustManagerFactory;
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
import org.bouncycastle.asn1.DEROctetString;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "h2={0},tls={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpsIpIdentityInteropTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, "TLSv1.2" }, new Object[] { false, "TLSv1.3" }, new Object[] { true, "TLSv1.2" }, new Object[] { true, "TLSv1.3" });
    }

    private final boolean h2;
    private final String  version;

    public HttpsIpIdentityInteropTest(boolean h2, String version) {
        this.h2 = h2;
        this.version = version;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ipv4SanMatchesIpv4Reference() throws Exception {
        check(false, "127.0.0.1", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitIpv4PeerHostKeepsExistingTrailingDotNormalization() throws Exception {
        check(false, "127.0.0.1.", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bracketedMappedIpv6PeerHostKeepsExistingNormalization() throws Exception {
        check(true, "[::ffff:127.0.0.1]", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void mappedIpv6SanMatchesMappedIpv6Reference() throws Exception {
        check(true, "::ffff:127.0.0.1", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ipv4SanDoesNotMatchMappedIpv6Reference() throws Exception {
        check(false, "::ffff:127.0.0.1", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void mappedIpv6SanDoesNotMatchIpv4Reference() throws Exception {
        check(true, "127.0.0.1", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void mappedIpv6SanMatchesExpandedReference() throws Exception {
        check(true, "0:0:0:0:0:ffff:7f00:1", true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void certificateWithBothAddressWidthsAcceptsEitherIdentity() throws Exception {
        check(true, "127.0.0.1", true, true);
        check(true, "::ffff:127.0.0.1", true, true);
    }

    private void check(boolean mapped, String reference, boolean accepted) throws Exception {
        check(mapped, reference, accepted, false);
    }

    private void check(boolean mapped, String reference, boolean accepted, boolean both) throws Exception {
        try (Peer peer = new Peer(mapped, both)) {
            NetManager manager = new NetManager();
            CompletableFuture<String> result = new CompletableFuture<>();

            try {
                SslConfig ssl = new SslConfig();
                ssl.setSslContext(peer.clientContext);
                ssl.setProtocols(new String[] { version });
                ssl.setAppProtocol(new String[] { h2 ? "h2" : "http/1.1" });
                ssl.setPeerHost(reference);
                ssl.setEndpointAlgorithm("HTTPS");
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
                            request.addHeader(HttpHeaderNames.HOST, reference.indexOf(':') >= 0 && !reference.startsWith("[") ? "[" + reference + "]" : reference);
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
                if (accepted) {
                    assertEquals("200:verified", result.get(5, TimeUnit.SECONDS));
                    assertEquals(1, peer.requests.get());
                    assertEquals(version + ":" + (h2 ? "h2" : "http/1.1"), peer.negotiated.get(5, TimeUnit.SECONDS));
                } else {
                    try {
                        String response = result.get(5, TimeUnit.SECONDS);
                        fail("accepted different SAN address octets: " + response);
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
        private final Server                    server     = new Server();
        private final ServerConnector           connector;
        private final SSLContext                clientContext;
        private final AtomicInteger             requests   = new AtomicInteger();
        private final CompletableFuture<String> negotiated = new CompletableFuture<>();

        private Peer(boolean mapped, boolean both) throws Exception {
            PrivateKey key;
            X509Certificate original;
            try (InputStream pem = getClass().getResourceAsStream("/ssl/interop-localhost.key"); InputStream cert = getClass().getResourceAsStream("/ssl/interop-localhost.crt")) {
                key = SslUtils.toPrivateKey(pem, null);
                original = SslUtils.toX509Certificates(cert)[0];
            }
            byte[] address = mapped ? new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, -1, -1, 127, 0, 0, 1 } : new byte[] { 127, 0, 0, 1 };
            X500Principal subject = new X500Principal("CN=identity.invalid");
            JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(subject, BigInteger.valueOf(mapped ? 16 : 4), Date.from(Instant.parse("2020-01-01T00:00:00Z")), Date.from(Instant.parse("2040-01-01T00:00:00Z")), subject, original.getPublicKey());
            GeneralName name = new GeneralName(GeneralName.iPAddress, new DEROctetString(address));
            GeneralName[] names = both ? new GeneralName[] { name, new GeneralName(GeneralName.iPAddress, new DEROctetString(new byte[] { 127, 0, 0, 1 })) } : new GeneralName[] { name };
            builder.addExtension(Extension.subjectAlternativeName, false, new GeneralNames(names));
            byte[] encoded = builder.build(new JcaContentSignerBuilder("SHA256withRSA").build(key)).getEncoded();
            X509Certificate certificate = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(new ByteArrayInputStream(encoded));
            byte[] actual = DEROctetString.getInstance(GeneralNames.fromExtensions(new org.bouncycastle.cert.X509CertificateHolder(encoded).getExtensions(), Extension.subjectAlternativeName).getNames()[0].getName()).getOctets();
            assertArrayEquals(address, actual, "fixture SAN must preserve the selected octet width");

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
                }
            });
            HttpConfiguration http = new HttpConfiguration();
            connector = new ServerConnector(server, encrypted, alpn, h2 ? new HTTP2ServerConnectionFactory(http) : new HttpConnectionFactory(http));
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
