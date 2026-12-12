/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.routing.H2CUpgradeServerDuplex;
import net.hasor.neta.codec.http.routing.Http2OverTlsRoute;
import net.hasor.neta.codec.http.routing.HttpAggregatorOverTlsRoute;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.io.ssl.SslHandshakeListener;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0},default={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpAlpnFallbackInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TLSv1.2", "h2" }, new Object[] { "TLSv1.3", "h2" }, new Object[] { "TLSv1.2", "http/1.1" }, new Object[] { "TLSv1.3", "http/1.1" });
    }

    private final String     protocol;
    private final String     fallback;
    private final InteropTls tls;

    public HttpAlpnFallbackInteropTest(String protocol, String fallback) throws Exception {
        this.protocol = protocol;
        this.fallback = fallback;
        this.tls = new InteropTls();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyWithoutAlpnCannotSelectNetaHttp2FromADefault() throws Exception {
        netaServer(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyNegotiationOverridesTheNetaServerDefault() throws Exception {
        netaServer(true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaClientCannotTreatItsDefaultAsJettyNegotiation() throws Exception {
        netaClient(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyNegotiationOverridesTheNetaClientDefault() throws Exception {
        netaClient(true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aggregateRouteIgnoresH2cUpgradeOverTls() throws Exception {
        netaServer(true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aggregateRouteWithoutAlpnKeepsHttp1() throws Exception {
        netaServer(false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void registeredHttp10AlpnRemainsUsable() throws Exception {
        for (boolean aggregate : new boolean[] { false, true }) {
            netaServer(true, aggregate, false, "http/1.0");
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void existingHttp1TlsConnectionCannotUpgradeToH2c() throws Exception {
        netaServer(true, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aggregateRouteServesNegotiatedHttp2ToOkHttp() throws Exception {
        negotiatedHttpToOkHttp(null, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requiredCipherRemainsAvailableWithAnExactTlsVersion() throws Exception {
        negotiatedHttpToOkHttp(StringUtils.equals("TLSv1.2", protocol) ? "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256" : "TLS_AES_128_GCM_SHA256", true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11OnMixedListenerRetainsItsTlsCipherPolicy() throws Exception {
        String cipher = StringUtils.equals("TLSv1.2", protocol) ? "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA" : "TLS_AES_128_GCM_SHA256";
        negotiatedHttpToOkHttp(cipher, false);
    }

    private void negotiatedHttpToOkHttp(String cipher, boolean http2) throws Exception {
        try (NetaEndpoint server = new NetaEndpoint(true, 0, true)) {
            okhttp3.ConnectionSpec.Builder spec = new okhttp3.ConnectionSpec.Builder(okhttp3.ConnectionSpec.MODERN_TLS).tlsVersions(protocol);
            if (cipher != null) {
                spec.cipherSuites(cipher);
            }
            okhttp3.OkHttpClient client = new okhttp3.OkHttpClient.Builder().sslSocketFactory(tls.clientContext.getSocketFactory(), tls.trustManager).connectionSpecs(java.util.Collections.singletonList(spec.build())).protocols(Arrays.asList(okhttp3.Protocol.HTTP_2, okhttp3.Protocol.HTTP_1_1)).callTimeout(5, TimeUnit.SECONDS).build();
            String alpn = http2 ? "h2" : "http/1.1";
            server.config.setAppProtocolSelector((channel, offered) -> offered.contains(alpn) ? alpn : null);
            try {
                for (String path : new String[] { "/first", "/second" }) {
                    okhttp3.Request request = new okhttp3.Request.Builder().url("https://localhost:" + server.listener.getListenPort() + path).build();
                    try (okhttp3.Response response = client.newCall(request).execute()) {
                        assertEquals(http2 ? okhttp3.Protocol.HTTP_2 : okhttp3.Protocol.HTTP_1_1, response.protocol());
                        assertEquals(200, response.code());
                        assertEquals(path, response.body().string());
                        assertEquals(protocol, response.handshake().tlsVersion().javaName());
                        if (cipher != null) {
                            assertEquals(cipher, response.handshake().cipherSuite().javaName());
                        }
                        assertEquals(alpn, server.ssl.get().getApplicationProtocol());
                    }
                }
                assertEquals(http2 ? "h2" : "h1", server.selected.get(5, TimeUnit.SECONDS));
                assertEquals(1, server.connections.get());
                assertEquals(2, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            } finally {
                client.connectionPool().evictAll();
                client.dispatcher().executorService().shutdownNow();
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aggregateRouteCannotOverrideAlpnWithAPriPreface() throws Exception {
        for (boolean alpn : new boolean[] { false, true }) {
            try (NetaEndpoint server = new NetaEndpoint(true, 0, true); SSLSocket client = (SSLSocket) tls.clientContext.getSocketFactory().createSocket("localhost", server.listener.getListenPort())) {
                client.setSoTimeout(5000);
                SSLParameters parameters = client.getSSLParameters();
                parameters.setProtocols(new String[] { protocol });
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                parameters.setApplicationProtocols(alpn ? new String[] { "http/1.1" } : new String[0]);
                client.setSSLParameters(parameters);
                client.startHandshake();

                assertEquals(alpn ? "http/1.1" : "", client.getApplicationProtocol());
                assertEquals(protocol, client.getSession().getProtocol());
                client.getOutputStream().write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                client.getOutputStream().flush();
                assertEquals("h1", server.selected.get(5, TimeUnit.SECONDS));
                byte[] response = client.getInputStream().readNBytes(4096);
                assertTrue(new String(response, StandardCharsets.US_ASCII).startsWith("HTTP/1.1 505 "), "HTTP/1 parser must reject the HTTP/2 preface");
                assertTrue(response.length < 4096, "error response must end with connection closure");
                assertEquals(0, server.requests.get());
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientOfferingH2cOverTlsNegotiatesHttp11Instead() throws Exception {
        for (boolean aggregate : new boolean[] { false, true }) {
            try (NetaEndpoint server = new NetaEndpoint(true, 0, aggregate); SSLSocket client = (SSLSocket) tls.clientContext.getSocketFactory().createSocket("localhost", server.listener.getListenPort())) {
                client.setSoTimeout(5000);
                SSLParameters parameters = client.getSSLParameters();
                parameters.setProtocols(new String[] { protocol });
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                parameters.setApplicationProtocols(new String[] { "h2c", "http/1.1" });
                client.setSSLParameters(parameters);
                client.startHandshake();

                assertEquals("http/1.1", client.getApplicationProtocol());
                assertEquals(protocol, client.getSession().getProtocol());
                client.getOutputStream().write("GET /alpn HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                client.getOutputStream().flush();

                String response = new String(client.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
                assertEquals("h1", server.selected.get(5, TimeUnit.SECONDS));
                assertTrue(response.startsWith("HTTP/1.1 200 "), response);
                assertTrue(response.endsWith("\r\n\r\n/alpn"), response);
                assertEquals(1, server.requests.get());
            }
        }
    }

    private void netaServer(boolean alpn) throws Exception {
        netaServer(alpn, false);
    }

    private void netaServer(boolean alpn, boolean aggregate) throws Exception {
        netaServer(alpn, aggregate, false);
    }

    private void netaServer(boolean alpn, boolean aggregate, boolean lateUpgrade) throws Exception {
        netaServer(alpn, aggregate, lateUpgrade, "http/1.1");
    }

    private void netaServer(boolean alpn, boolean aggregate, boolean lateUpgrade, String application) throws Exception {
        boolean http10 = StringUtils.equals("http/1.0", application);
        AtomicReference<SSLEngine> engine = new AtomicReference<>();
        SslContextFactory.Client ssl = new SslContextFactory.Client() {
            @Override
            public void customize(SSLEngine value) {
                super.customize(value);
                SSLParameters parameters = value.getSSLParameters();
                parameters.setApplicationProtocols(alpn ? new String[] { application } : new String[0]);
                value.setSSLParameters(parameters);
                engine.set(value);
            }
        };
        ssl.setSslContext(tls.clientContext);
        ssl.setIncludeProtocols(protocol);
        ssl.setEndpointIdentificationAlgorithm("HTTPS");
        HttpClient client = new HttpClient(ssl);
        client.setMaxConnectionsPerDestination(1);
        client.setConnectTimeout(5000);
        try (NetaEndpoint server = new NetaEndpoint(true, 0, aggregate)) {
            if (http10) {
                server.config.setAppProtocol(new String[] { application });
            }
            try {
                client.start();
                for (String path : new String[] { "/first", "/second" }) {
                    org.eclipse.jetty.client.api.Request request = client.newRequest("https://localhost:" + server.listener.getListenPort() + path);
                    if (http10) {
                        request.version(org.eclipse.jetty.http.HttpVersion.HTTP_1_0);
                        request.header("Connection", "keep-alive");
                    }
                    byte[] body = new byte[!http10 && aggregate && StringUtils.equals(path, "/second") ? 8193 : 0];
                    if (body.length > 0) {
                        for (int i = 0; i < body.length; i++)
                            body[i] = (byte) (i * 31);
                        request.method("POST").content(new org.eclipse.jetty.client.util.InputStreamContentProvider(new java.io.ByteArrayInputStream(body)));
                    }
                    if (!http10 && aggregate && (!lateUpgrade || StringUtils.equals(path, "/second"))) {
                        request.header("Connection", "Upgrade, HTTP2-Settings");
                        request.header("Upgrade", "h2c");
                        request.header("HTTP2-Settings", "AAMAAABk");
                    }
                    ContentResponse response = request.timeout(5, TimeUnit.SECONDS).send();
                    assertEquals(200, response.getStatus());
                    assertEquals(http10 ? org.eclipse.jetty.http.HttpVersion.HTTP_1_0 : org.eclipse.jetty.http.HttpVersion.HTTP_1_1, response.getVersion());
                    assertEquals(path, response.getContentAsString());
                    assertArrayEquals(body, server.bodies.poll(5, TimeUnit.SECONDS));
                    assertEquals(protocol, engine.get().getSession().getProtocol());
                    assertEquals(alpn ? application : "", engine.get().getApplicationProtocol());
                    assertEquals(alpn ? application : null, server.ssl.get().getApplicationProtocol());
                    server.config.setDefaultAppProtocol("h2");
                }

                assertEquals("h1", server.selected.get(5, TimeUnit.SECONDS));
                assertEquals(1, server.connections.get());
                assertEquals(2, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            } finally {
                client.stop();
            }
        }
    }

    private void netaClient(boolean alpn) throws Exception {
        try (JettyEndpoint server = new JettyEndpoint(alpn); NetaEndpoint client = new NetaEndpoint(false, server.connector.getLocalPort())) {
            assertEquals("h1", client.selected.get(5, TimeUnit.SECONDS));
            for (String path : new String[] { "/first", "/second" }) {
                FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, path);
                request.addHeader(HttpHeaderNames.HOST, "localhost:" + server.connector.getLocalPort());
                client.channel.sendData(request).get(5, TimeUnit.SECONDS);
                FullHttpResponse response = client.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, "no HTTP/1.1 response; errors=" + client.errors);
                try {
                    assertEquals(HttpStatus.OK, response.status());
                    assertEquals(HttpVersion.HTTP_1_1, response.protocolVersion());
                    assertEquals(path, new String(response.content().asByteArray(), StandardCharsets.UTF_8));
                    assertEquals(alpn ? "http/1.1" : "", server.negotiated.get(5, TimeUnit.SECONDS));
                    assertEquals(alpn ? "http/1.1" : null, client.ssl.get().getApplicationProtocol());
                    client.config.setDefaultAppProtocol("h2");
                } finally {
                    response.release();
                }
            }

            assertEquals(2, server.requests.get());
            assertTrue(client.errors.isEmpty(), client.errors.toString());
        }
    }

    private final class NetaEndpoint implements AutoCloseable {
        private final NetManager                      manager     = new NetManager();
        private final SslConfig                       config;
        private final AtomicReference<SslContext>     ssl         = new AtomicReference<>();
        private final CompletableFuture<String>       selected    = new CompletableFuture<>();
        private final AtomicInteger                   connections = new AtomicInteger();
        private final AtomicInteger                   requests    = new AtomicInteger();
        private final BlockingQueue<byte[]>           bodies      = new LinkedBlockingQueue<>();
        private final Queue<Throwable>                errors      = new ConcurrentLinkedQueue<>();
        private final BlockingQueue<FullHttpResponse> responses   = new LinkedBlockingQueue<>();
        private final NetListen                       listener;
        private final NetChannel                      channel;

        private NetaEndpoint(boolean server, int port) throws Exception {
            this(server, port, false);
        }

        private NetaEndpoint(boolean server, int port, boolean aggregate) throws Exception {
            config = tls.netaConfig(server, "h2", "http/1.1");
            config.setProtocols(new String[] { protocol });
            config.setDefaultAppProtocol(fallback);
            if (!server) {
                config.setPeerHost("localhost");
                config.setEndpointAlgorithm("HTTPS");
            }
            ProtoInitializer initializer = stack -> {
                ProtoConfig limits = new ProtoConfig();
                if (aggregate) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                connections.incrementAndGet();
                stack.getChannel().subscribe(payload -> payload.getError() != null, SubscribeMode.SYNC, payload -> {
                    errors.add(payload.getError());
                });
                stack.addLast("ssl", limits, new SslDuplex(config) {
                    @Override
                    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
                        super.onInit(name, rcvSize, sndSize, context);
                        ssl.set(context.context(SslContext.class));
                    }
                });
                ProtoHelper.standard(limits).nextRouteAsStatic("alpn", aggregate ? new HttpAggregatorOverTlsRoute() : new Http2OverTlsRoute(), routing -> {
                    routing.branchByInitializer(HttpRouteKey.BRANCH_H1, branch -> {
                        if (server) {
                            branch.addLast("http", limits, new HttpServerDuplex());
                            if (aggregate) {
                                branch.addLast("h2c", limits, new H2CUpgradeServerDuplex(routing.control()));
                            }
                            branch.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                            branch.addLastDecoder("reply", limits, new ProtoHandler<FullHttpRequest, Object>() {
                                @Override
                                public void onActive(ProtoContext context) {
                                    selected.complete("h1");
                                }

                                @Override
                                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                                    while (src.hasMore()) {
                                        FullHttpRequest request = src.takeMessage();
                                        try {
                                            requests.incrementAndGet();
                                            bodies.add(request.content().asByteArray());
                                            byte[] body = request.uri().getBytes(StandardCharsets.UTF_8);
                                            FullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(body));
                                            if (request.protocolVersion() == HttpVersion.HTTP_1_0) {
                                                response.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                                            }
                                            response.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length));
                                            context.sendData(response).onFailed(done -> errors.add(done.getCause()));
                                        } finally {
                                            request.release();
                                        }
                                    }
                                    return ProtoStatus.Next;
                                }
                            });
                        } else {
                            branch.addLast("http", limits, new HttpClientDuplex());
                            branch.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
                            branch.addLastDecoder("response", limits, new ProtoHandler<FullHttpResponse, Object>() {
                                @Override
                                public void onActive(ProtoContext context) {
                                    selected.complete("h1");
                                }

                                @Override
                                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                                    while (src.hasMore())
                                        responses.add(src.takeMessage());
                                    return ProtoStatus.Next;
                                }
                            });
                        }
                    });
                    routing.branchByInitializer(HttpRouteKey.BRANCH_H2, branch -> {
                        branch.addLast("frame", limits, new Http2FrameDuplex(server));
                        branch.addLast("object", limits, new Http2ObjectDuplex(server));
                        if (server) {
                            branch.addLast("aggregate", limits, new HttpServerDuplexAggregator());
                        }
                        branch.addLastDecoder("http2", limits, new ProtoHandler<HttpObject, Object>() {
                            @Override
                            public void onActive(ProtoContext context) {
                                selected.complete("h2");
                            }

                            @Override
                            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                                while (src.hasMore()) {
                                    HttpObject message = src.takeMessage();
                                    try {
                                        if (server && message instanceof FullHttpRequest request) {
                                            requests.incrementAndGet();
                                            byte[] body = request.uri().getBytes(StandardCharsets.UTF_8);
                                            FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.wrap(body));
                                            response.streamId(request.streamId());
                                            response.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length));
                                            context.sendData(response).onFailed(done -> errors.add(done.getCause()));
                                        }
                                    } finally {
                                        if (message != null) {
                                            message.release();
                                        }
                                    }
                                }
                                return ProtoStatus.Next;
                            }
                        });
                    });
                }).config(stack);
            };
            try {
                if (server) {
                    listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, TcpProvider.newConfig());
                    channel = null;
                } else {
                    listener = null;
                    channel = manager.connectSync(new InetSocketAddress("127.0.0.1", port), initializer, TcpProvider.newConfig());
                }
            } catch (Exception | Error error) {
                close();
                throw error;
            }
        }

        @Override
        public void close() throws IOException {
            manager.shutdown();
            FullHttpResponse response;
            while ((response = responses.poll()) != null)
                response.release();
        }
    }

    private final class JettyEndpoint implements AutoCloseable {
        private final Server                    server     = new Server();
        private final ServerConnector           connector;
        private final CompletableFuture<String> negotiated = new CompletableFuture<>();
        private final AtomicInteger             requests   = new AtomicInteger();

        private JettyEndpoint(boolean alpn) throws Exception {
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(tls.serverContext);
            ssl.setIncludeProtocols(protocol);
            ALPNServerConnectionFactory application = new ALPNServerConnectionFactory("http/1.1");
            SslConnectionFactory encrypted = new SslConnectionFactory(ssl, alpn ? application.getProtocol() : "http/1.1");
            encrypted.addBean(new SslHandshakeListener() {
                @Override
                public void handshakeSucceeded(Event event) {
                    negotiated.complete(event.getSSLEngine().getApplicationProtocol());
                }
            });
            connector = alpn ? new ServerConnector(server, encrypted, application, new HttpConnectionFactory()) : new ServerConnector(server, encrypted, new HttpConnectionFactory());
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            server.addConnector(connector);
            server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    requests.incrementAndGet();
                    byte[] body = target.getBytes(StandardCharsets.UTF_8);
                    response.setStatus(200);
                    response.setContentLength(body.length);
                    response.getOutputStream().write(body);
                    base.setHandled(true);
                }
            });

            try {
                server.start();
            } catch (Exception | Error error) {
                server.stop();
                throw error;
            }
        }

        @Override
        public void close() throws Exception {
            server.stop();
        }
    }
}
