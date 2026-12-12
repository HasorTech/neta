/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.tls;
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
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.DefaultFullHttpRequest;
import net.hasor.neta.codec.http.FullHttpRequest;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@ParameterizedClass(name = "tls={0},assembly={1},alpn={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2DirectAlpnInteropTest {
    public static Collection<Object[]> parameters() {
        Collection<Object[]> values = new ArrayList<>();
        for (String version : new String[] { "TLSv1.2", "TLSv1.3" }) {
            for (int assembly = 0; assembly < 4; assembly++) {
                for (String alpn : new String[] { null, "http/1.1", "h2c", "H2", "neta-test" }) {
                    values.add(new Object[] { version, assembly, alpn });
                }
            }
        }

        return values;
    }

    private final String     version;
    private final int        assembly;
    private final String     alpn;
    private final InteropTls tls;

    public Http2DirectAlpnInteropTest(String version, int assembly, String alpn) throws Exception {
        this.version = version;
        this.assembly = assembly;
        this.alpn = alpn;
        this.tls = new InteropTls();
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverRejectsWithoutSendingHttp2Bytes() throws Exception {
        try (NetaEndpoint server = new NetaEndpoint(true, 0); SSLSocket peer = (SSLSocket) tls.clientContext.getSocketFactory().createSocket("localhost", server.port)) {
            peer.setSoTimeout(5000);
            SSLParameters parameters = peer.getSSLParameters();
            parameters.setProtocols(new String[] { version });
            parameters.setApplicationProtocols(alpn == null ? new String[0] : new String[] { alpn });
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            peer.setSSLParameters(parameters);
            peer.startHandshake();

            assertEquals(version, peer.getSession().getProtocol());
            assertEquals(StringUtils.defaultString(alpn), peer.getApplicationProtocol());
            assertEquals(-1, peer.getInputStream().read(), "HTTP/2 bytes must not follow missing or non-h2 ALPN");
            server.assertRejected();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientRejectsJettyWithoutSendingHttp2Bytes() throws Exception {
        try (JettyEndpoint server = new JettyEndpoint(); NetaEndpoint client = new NetaEndpoint(false, server.port())) {
            assertEquals(version + ":" + (StringUtils.defaultString(alpn)), server.negotiated.get(5, TimeUnit.SECONDS));
            assertEquals(0L, server.firstBytesOrEof.get(5, TimeUnit.SECONDS).longValue(), "HTTP/2 bytes must not follow missing or non-h2 ALPN");
            client.assertRejected();
            assertEquals(0L, server.closedBytes.get(5, TimeUnit.SECONDS).longValue());
            if (assembly < 2) {
                assertNotNull(client.requestBody);
                assertEquals(0, client.requestBody.refCnt(), "rejected queued body must be released before fixture teardown");
            }
        }
    }

    private final class NetaEndpoint implements AutoCloseable {
        private final    NetManager                   manager = new NetManager();
        private final    CompletableFuture<Throwable> failure = new CompletableFuture<>();
        private volatile ByteBuf                      requestBody;
        private final    int                          port;

        private NetaEndpoint(boolean server, int port) throws Exception {
            SslConfig config = tls.netaConfig(server, alpn == null ? new String[0] : new String[] { alpn });
            config.setProtocols(new String[] { version });
            config.setDefaultAppProtocol("h2");
            if (!server) {
                config.setPeerHost("localhost");
                config.setEndpointAlgorithm("HTTPS");
            }
            ProtoConfig limits = new ProtoConfig();
            limits.setRcvSlotSize(1);
            limits.setSndSlotSize(1);
            ProtoInitializer initializer = stack -> {
                stack.getChannel().subscribe(payload -> payload.getError() != null, SubscribeMode.SYNC, payload -> failure.complete(payload.getError()));
                stack.addLast("ssl", limits, new SslDuplex(config));
                if ((assembly & 1) == 0) {
                    stack.addLast("frames", limits, new Http2FrameDuplex(server));
                } else {
                    stack.addLastDecoder("frame-in", limits, new Http2FrameDecoder(server));
                    stack.addLastEncoder("frame-out", limits, new Http2FrameEncoder());
                }
                boolean raw = assembly >= 2;
                if (!raw) {
                    stack.addLast("objects", limits, new Http2ObjectDuplex(server));
                }
                stack.addLastDecoder("application", limits, new ProtoHandler<Object, Object>() {
                    @Override
                    public void onActive(ProtoContext context) {
                        if (raw) {
                            context.sendData(server ? Http2Frame.settings(0, new byte[0]) : new Http2Frame(-1, 0, 0, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII)));
                        } else if (!server) {
                            requestBody = context.byteBufAllocator().buffer(32768, 32768);
                            requestBody.writeBytes(new byte[32768]);
                            requestBody.markWriter();
                            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/", requestBody).streamId(1);
                            request.addHeader("Host", "localhost");
                            request.addHeader("Content-Length", "32768");
                            context.sendData(request);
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
            Throwable cause = failure.get(5, TimeUnit.SECONDS);
            Throwable original = cause;

            while (cause != null && (cause.getMessage() == null || !cause.getMessage().contains("ALPN"))) {
                cause = cause.getCause();
            }
            assertNotNull(cause, "missing ALPN rejection: " + original);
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
        private final CompletableFuture<Long>   firstBytesOrEof = new CompletableFuture<>();
        private final CompletableFuture<Long>   closedBytes     = new CompletableFuture<>();

        private JettyEndpoint() throws Exception {
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(tls.serverContext);
            ssl.setIncludeProtocols(version);
            String wireProtocol = alpn == null ? "raw" : alpn;
            ALPNServerConnectionFactory application = alpn == null ? null : new ALPNServerConnectionFactory(alpn);
            SslConnectionFactory encrypted = new SslConnectionFactory(ssl, application == null ? wireProtocol : application.getProtocol());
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
            // Observes protocol confusion without interpreting HTTP/2 as the negotiated protocol.
            AbstractConnectionFactory protocol = new AbstractConnectionFactory(wireProtocol) {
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
                                firstBytesOrEof.completeExceptionally(error);
                                closedBytes.completeExceptionally(error);
                                endpoint.close();
                            }
                        }
                    }, connector, endpoint);
                }
            };
            connector = application == null ? new ServerConnector(server, encrypted, protocol) : new ServerConnector(server, encrypted, application, protocol);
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
