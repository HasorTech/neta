/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpClientDuplex;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0},aggregate={1},alpn={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpUnknownAlpnInteropTest {
    public static Collection<Object[]> parameters() {
        Collection<Object[]> values = new ArrayList<>();
        for (String tls : new String[] { "TLSv1.2", "TLSv1.3" }) {
            for (boolean aggregate : new boolean[] { false, true }) {
                for (String alpn : new String[] { "h2c", "H2", "HTTP/1.1", "neta-test" }) {
                    values.add(new Object[] { tls, aggregate, alpn });
                }
            }
        }

        return values;
    }

    private final String     version;
    private final boolean    aggregate;
    private final String     alpn;
    private final InteropTls tls;

    public HttpUnknownAlpnInteropTest(String version, boolean aggregate, String alpn) throws Exception {
        this.version = version;
        this.aggregate = aggregate;
        this.alpn = alpn;
        this.tls = new InteropTls();
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaServerRejectsUnknownNegotiationWithoutHttpBytes() throws Exception {
        try (NetaEndpoint server = new NetaEndpoint(true, 0); SSLSocket client = (SSLSocket) tls.clientContext.getSocketFactory().createSocket("localhost", server.port)) {
            client.setSoTimeout(5000);
            SSLParameters parameters = client.getSSLParameters();
            parameters.setProtocols(new String[] { version });
            parameters.setApplicationProtocols(new String[] { alpn });
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            client.setSSLParameters(parameters);
            client.startHandshake();

            assertEquals(alpn, client.getApplicationProtocol());
            assertEquals(version, client.getSession().getProtocol());
            server.assertRejected();
            assertEquals(-1, client.getInputStream().read(), "HTTP bytes must not follow an unsupported ALPN selection");
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaClientRejectsJettyNegotiationWithoutHttpBytes() throws Exception {
        try (JettyEndpoint server = new JettyEndpoint(); NetaEndpoint client = new NetaEndpoint(false, server.port())) {
            client.assertRejected();
            assertEquals(alpn, server.negotiated.get(5, TimeUnit.SECONDS));
            assertEquals(0L, server.closedBytes.get(5, TimeUnit.SECONDS).longValue(), "HTTP bytes must not follow an unsupported ALPN selection");
        }
    }

    private final class NetaEndpoint implements AutoCloseable {
        private final NetManager                  manager     = new NetManager();
        private final AtomicReference<SslContext> ssl         = new AtomicReference<>();
        private final CompletableFuture<Object>   outcome     = new CompletableFuture<>();
        private final AtomicInteger               activations = new AtomicInteger();
        private final int                         port;

        private NetaEndpoint(boolean server, int port) throws Exception {
            SslConfig config = tls.netaConfig(server, alpn);
            config.setProtocols(new String[] { version });
            config.setDefaultAppProtocol("http/1.1");
            if (!server) {
                config.setPeerHost("localhost");
                config.setEndpointAlgorithm("HTTPS");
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
                        ssl.set(context.context(SslContext.class));
                    }
                });
                ProtoHelper.standard(limits).nextRouteAsStatic("alpn", aggregate ? new HttpAggregatorOverTlsRoute() : new Http2OverTlsRoute(), routing -> {
                    routing.branchByInitializer(HttpRouteKey.BRANCH_H1, branch -> {
                        if (server) {
                            branch.addLast("http", limits, new HttpServerDuplex());
                        } else {
                            branch.addLast("http", limits, new HttpClientDuplex());
                        }
                        branch.addLastDecoder("observe", limits, observer("h1"));
                    });
                    routing.branchByInitializer(HttpRouteKey.BRANCH_H2, branch -> {
                        branch.addLast("frames", limits, new Http2FrameDuplex(server));
                        branch.addLast("objects", limits, new Http2ObjectDuplex(server));
                        branch.addLastDecoder("observe", limits, observer("h2"));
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

        private ProtoHandler<HttpObject, Object> observer(String branch) {
            return new ProtoHandler<HttpObject, Object>() {
                @Override
                public void onActive(ProtoContext context) {
                    activations.incrementAndGet();
                    outcome.complete(branch);
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                    src.skipMessage(src.queueSize());
                    return ProtoStatus.Next;
                }
            };
        }

        private void assertRejected() throws Exception {
            Object result = outcome.get(5, TimeUnit.SECONDS);
            assertInstanceOf(Throwable.class, result, "unsupported ALPN " + alpn + " activated HTTP branch: " + result);
            Throwable cause = (Throwable) result;
            while (cause != null && (cause.getMessage() == null || !cause.getMessage().contains("ALPN")))
                cause = cause.getCause();

            assertNotNull(cause, "missing ALPN rejection cause: " + result);
            assertEquals(alpn, ssl.get().getApplicationProtocol());
            assertEquals(0, activations.get());
        }

        @Override
        public void close() throws IOException {
            manager.shutdown();
        }
    }

    private final class JettyEndpoint implements AutoCloseable {
        private final Server                    server      = new Server();
        private final ServerConnector           connector;
        private final CompletableFuture<String> negotiated  = new CompletableFuture<>();
        private final CompletableFuture<Long>   closedBytes = new CompletableFuture<>();

        private JettyEndpoint() throws Exception {
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(tls.serverContext);
            ssl.setIncludeProtocols(version);
            ALPNServerConnectionFactory application = new ALPNServerConnectionFactory(alpn);
            SslConnectionFactory encrypted = new SslConnectionFactory(ssl, application.getProtocol());
            encrypted.addBean(new SslHandshakeListener() {
                @Override
                public void handshakeSucceeded(Event event) {
                    negotiated.complete(event.getSSLEngine().getApplicationProtocol());
                }
            });
            AbstractConnectionFactory protocol = new AbstractConnectionFactory(alpn) {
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
                                    BufferUtil.clear(buffer);
                                }
                                if (count < 0) {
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
