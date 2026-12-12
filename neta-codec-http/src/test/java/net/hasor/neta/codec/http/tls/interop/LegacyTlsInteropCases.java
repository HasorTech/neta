/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.routing.Http2OverTlsRoute;
import net.hasor.neta.codec.http.routing.HttpAggregatorOverTlsRoute;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.io.AbstractConnection;
import org.eclipse.jetty.io.Connection;
import org.eclipse.jetty.io.EndPoint;
import org.eclipse.jetty.io.ssl.SslHandshakeListener;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.util.BufferUtil;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@Tag("test-fixture")
@ParameterizedClass(name = "tls={0},aggregate={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class LegacyTlsInteropCases {
    public static Collection<Object[]> parameters() {
        Collection<Object[]> values = new ArrayList<>();
        for (String version : new String[] { "TLSv1", "TLSv1.1" }) {
            for (boolean aggregate : new boolean[] { false, true }) {
                values.add(new Object[] { version, aggregate });
            }
        }

        return values;
    }

    private final String     version;
    private final boolean    aggregate;
    private final InteropTls tls;

    public LegacyTlsInteropCases(String version, boolean aggregate) throws Exception {
        this.version = version;
        this.aggregate = aggregate;
        this.tls = new InteropTls();
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverRejectsH2OnLegacyTlsBeforeSendingSettings() throws Exception {
        try (NetaEndpoint server = new NetaEndpoint(true, 0); SSLSocket client = (SSLSocket) tls.clientContext.getSocketFactory().createSocket("localhost", server.port)) {
            client.setSoTimeout(5000);
            SSLParameters parameters = client.getSSLParameters();
            parameters.setProtocols(new String[] { version });
            parameters.setApplicationProtocols(new String[] { "h2" });
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            client.setSSLParameters(parameters);
            client.startHandshake();

            assertEquals(version, client.getSession().getProtocol());
            assertEquals("h2", client.getApplicationProtocol());
            server.assertRejected();
            assertEquals(-1, client.getInputStream().read(), "HTTP/2 SETTINGS must not be sent on legacy TLS");
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientRejectsJettyLegacyTlsBeforeSendingPreface() throws Exception {
        try (JettyEndpoint server = new JettyEndpoint(); NetaEndpoint client = new NetaEndpoint(false, server.port())) {
            assertEquals(version + ":h2", server.negotiated.get(5, TimeUnit.SECONDS));
            client.assertRejected();
            assertEquals(0L, server.closedBytes.get(5, TimeUnit.SECONDS).longValue(), "HTTP/2 preface must not be sent on legacy TLS");
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void directServerRejectsLegacyTlsBeforeSendingSettings() throws Exception {
        assertDirectServerRejects(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawFrameServerRejectsLegacyTlsBeforeSendingSettings() throws Exception {
        assertDirectServerRejects(true);
    }

    private void assertDirectServerRejects(boolean raw) throws Exception {
        try (NetaEndpoint server = new NetaEndpoint(true, 0, "h2", raw ? Pipeline.DIRECT_FRAMES : Pipeline.DIRECT_OBJECTS); SSLSocket client = (SSLSocket) tls.clientContext.getSocketFactory().createSocket("localhost", server.port)) {
            client.setSoTimeout(5000);
            SSLParameters parameters = client.getSSLParameters();
            parameters.setProtocols(new String[] { version });
            parameters.setApplicationProtocols(new String[] { "h2" });
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            client.setSSLParameters(parameters);
            client.startHandshake();

            assertEquals(version, client.getSession().getProtocol());
            assertEquals("h2", client.getApplicationProtocol());
            try {
                assertEquals(-1, client.getInputStream().read(), "direct HTTP/2 must not send SETTINGS on legacy TLS");
            } catch (java.net.SocketTimeoutException error) {
                throw new AssertionError("ready=" + server.ssl.isReady() + ", protocol=" + server.ssl.getProtocol() + ", outcome=" + server.outcome.getNow(null), error);
            }
            server.assertRejected();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void directClientRejectsJettyLegacyTlsBeforeSendingPreface() throws Exception {
        assertDirectClientRejects(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawFrameClientRejectsJettyLegacyTlsBeforeSendingPreface() throws Exception {
        assertDirectClientRejects(true);
    }

    private void assertDirectClientRejects(boolean raw) throws Exception {
        try (JettyEndpoint server = new JettyEndpoint(); NetaEndpoint client = new NetaEndpoint(false, server.port(), "h2", raw ? Pipeline.DIRECT_FRAMES : Pipeline.DIRECT_OBJECTS)) {
            assertEquals(version + ":h2", server.negotiated.get(5, TimeUnit.SECONDS));
            assertEquals(0L, server.firstBytesOrEof.get(5, TimeUnit.SECONDS).longValue(), "direct HTTP/2 sent application bytes on legacy TLS");
            client.assertRejected();
            assertEquals(0L, server.closedBytes.get(5, TimeUnit.SECONDS).longValue(), "direct HTTP/2 must not send a preface on legacy TLS");
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitlyEnabledLegacyTlsRemainsUsableForHttp1() throws Exception {
        try (NetaEndpoint server = new NetaEndpoint(true, 0, "http/1.1"); SSLSocket client = (SSLSocket) tls.clientContext.getSocketFactory().createSocket("localhost", server.port)) {
            client.setSoTimeout(5000);
            SSLParameters parameters = client.getSSLParameters();
            parameters.setProtocols(new String[] { version });
            parameters.setApplicationProtocols(new String[] { "http/1.1" });
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            client.setSSLParameters(parameters);
            client.startHandshake();

            assertEquals(version, client.getSession().getProtocol());
            assertEquals("http/1.1", client.getApplicationProtocol());
            client.getOutputStream().write("GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            client.getOutputStream().flush();
            byte[] response = client.getInputStream().readNBytes(4096);
            assertTrue(new String(response, StandardCharsets.US_ASCII).startsWith("HTTP/1.1 200 "));
            assertTrue(response.length < 4096, "response must finish with EOF");
        }
    }

    private enum Pipeline {
        ALPN_ROUTE,
        DIRECT_OBJECTS,
        DIRECT_FRAMES
    }

    private final class NetaEndpoint implements AutoCloseable {
        private final    NetManager                manager = new NetManager();
        private final    CompletableFuture<Object> outcome = new CompletableFuture<>();
        private volatile SslContext                ssl;
        private final    int                       port;

        private NetaEndpoint(boolean server, int port) throws Exception {
            this(server, port, "h2");
        }

        private NetaEndpoint(boolean server, int port, String application) throws Exception {
            this(server, port, application, Pipeline.ALPN_ROUTE);
        }

        private NetaEndpoint(boolean server, int port, String application, Pipeline pipeline) throws Exception {
            SslConfig config = tls.netaConfig(server, application);
            // A configured list is not the negotiated version: the peer permits only the old one.
            config.setProtocols(new String[] { version, "TLSv1.2", "TLSv1.3" });
            if (!server) {
                config.setPeerHost("localhost");
                config.setEndpointAlgorithm("HTTPS");
                config.setProtocols(new String[] { version });
            }

            ProtoConfig limits = new ProtoConfig();
            limits.setRcvSlotSize(1);
            limits.setSndSlotSize(1);
            ProtoInitializer initializer = stack -> {
                stack.getChannel().subscribe(payload -> payload.getError() != null, SubscribeMode.SYNC, payload -> outcome.complete(payload.getError()));
                stack.addLast("ssl", limits, new SslDuplex(config) {
                    @Override
                    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
                        super.onInit(name, rcvSize, sndSize, context);
                        ssl = context.context(SslContext.class);
                    }
                });

                if (pipeline != Pipeline.ALPN_ROUTE) {
                    if (aggregate) {
                        stack.addLastDecoder("frame-in", limits, new Http2FrameDecoder(server));
                        stack.addLastEncoder("frame-out", limits, new Http2FrameEncoder());
                    } else {
                        stack.addLast("frames", limits, new Http2FrameDuplex(server));
                    }
                    if (pipeline == Pipeline.DIRECT_OBJECTS) {
                        stack.addLast("objects", limits, new Http2ObjectDuplex(server));
                    }
                    stack.addLastDecoder("flush", limits, new ProtoHandler<Object, Object>() {
                        @Override
                        public void onActive(ProtoContext context) {
                            if (pipeline == Pipeline.DIRECT_FRAMES) {
                                context.sendData(server ? Http2Frame.settings(0, new byte[0]) : new Http2Frame(-1, 0, 0, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII)));
                            } else {
                                context.flush();
                            }
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                            src.skipMessage(src.queueSize());
                            return ProtoStatus.Next;
                        }
                    });
                    return;
                }

                ProtoHelper.standard(limits).nextRouteAsStatic("alpn", aggregate ? new HttpAggregatorOverTlsRoute() : new Http2OverTlsRoute(), routing -> {
                    routing.branchByInitializer(HttpRouteKey.BRANCH_H1, branch -> {
                        branch.addLast("http", limits, new HttpServerDuplex());
                        branch.addLast("aggregate", limits, new HttpServerDuplexAggregator());
                        branch.addLastDecoder("reply", limits, new ProtoHandler<FullHttpRequest, Object>() {
                            @Override
                            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                                while (src.hasMore()) {
                                    FullHttpRequest request = src.takeMessage();
                                    try {
                                        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
                                        response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                                        response.addHeader(HttpHeaderNames.CONNECTION, "close");
                                        context.sendData(response);
                                    } finally {
                                        request.release();
                                    }
                                }
                                return ProtoStatus.Next;
                            }
                        });
                    });
                    routing.branchByInitializer(HttpRouteKey.BRANCH_H2, branch -> {
                        branch.addLast("frames", limits, new Http2FrameDuplex(server));
                        branch.addLast("objects", limits, new Http2ObjectDuplex(server));
                        branch.addLastDecoder("observe", limits, new ProtoHandler<Object, Object>() {
                            @Override
                            public void onActive(ProtoContext context) {
                                outcome.complete("h2 activated");
                            }

                            @Override
                            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                                src.skipMessage(src.queueSize());
                                return ProtoStatus.Next;
                            }
                        });
                    });
                }).config(stack);
            };
            try {
                if (server) {
                    this.port = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, TcpProvider.newConfig()).getListenPort();
                } else {
                    this.port = port;
                    manager.connectSync(new InetSocketAddress("127.0.0.1", port), initializer, TcpProvider.newConfig());
                }
            } catch (Exception | Error error) {
                close();
                throw error;
            }
        }

        private void assertRejected() throws Exception {
            Object result = outcome.get(5, TimeUnit.SECONDS);
            assertInstanceOf(Throwable.class, result, "HTTP/2 over " + version + " must be rejected: " + result);
            Throwable cause = (Throwable) result;
            while (cause != null && (cause.getMessage() == null || !cause.getMessage().contains(version)))
                cause = cause.getCause();
            assertNotNull(cause, "rejection must identify the actual TLS version: " + result);
        }

        @Override
        public void close() throws IOException {
            manager.shutdown();
        }
    }

    private final class JettyEndpoint implements AutoCloseable {
        private final Server                    server          = new Server();
        private final ServerConnector           connector;
        private final CompletableFuture<String> negotiated      = new CompletableFuture<>();
        private final CompletableFuture<Long>   closedBytes     = new CompletableFuture<>();
        private final CompletableFuture<Long>   firstBytesOrEof = new CompletableFuture<>();

        private JettyEndpoint() throws Exception {
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(tls.serverContext);
            ssl.setExcludeProtocols("SSL", "SSLv2", "SSLv2Hello", "SSLv3");
            ssl.setIncludeProtocols(version);
            ssl.setExcludeCipherSuites();
            ssl.setIncludeCipherSuites("TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA");
            ALPNServerConnectionFactory application = new ALPNServerConnectionFactory("h2");
            SslConnectionFactory encrypted = new SslConnectionFactory(ssl, application.getProtocol());
            encrypted.addBean(new SslHandshakeListener() {
                @Override
                public void handshakeSucceeded(Event event) {
                    negotiated.complete(event.getSSLEngine().getSession().getProtocol() + ":" + event.getSSLEngine().getApplicationProtocol());
                }

                @Override
                public void handshakeFailed(Event event, Throwable failure) {
                    negotiated.completeExceptionally(failure);
                }
            });
            // Deliberately accepts the invalid combination to observe the client's own rejection.
            AbstractConnectionFactory protocol = new AbstractConnectionFactory("h2") {
                @Override
                public Connection newConnection(Connector connector, EndPoint endpoint) {
                    return configure(new AbstractConnection(endpoint, connector.getExecutor()) {
                        private long bytes;

                        @Override
                        public void onOpen() {
                            super.onOpen();
                            fillInterested();
                        }

                        @Override
                        public void onFillable() {
                            ByteBuffer buffer = BufferUtil.allocate(8192);
                            try {
                                int count;
                                while ((count = endpoint.fill(buffer)) > 0) {
                                    bytes += count;
                                    firstBytesOrEof.complete(bytes);
                                    BufferUtil.clear(buffer);
                                }
                                if (count < 0) {
                                    firstBytesOrEof.complete(bytes);
                                    closedBytes.complete(bytes);
                                    endpoint.close();
                                } else {
                                    fillInterested();
                                }
                            } catch (IOException error) {
                                closedBytes.completeExceptionally(error);
                                endpoint.close();
                            }
                        }
                    }, connector, endpoint);
                }
            };
            connector = new ServerConnector(server, encrypted, application, protocol);
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            server.addConnector(connector);

            try {
                server.start();
            } catch (Exception | Error error) {
                server.stop();
                throw error;
            }
        }

        private int port() {
            return connector.getLocalPort();
        }

        @Override
        public void close() throws Exception {
            server.stop();
        }
    }
}
