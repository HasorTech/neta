/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.tls;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HexFormat;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLHandshakeException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDecoder;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2FrameEncoder;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2ServerConnectionFactory;
import org.eclipse.jetty.io.Connection;
import org.eclipse.jetty.io.EndPoint;
import org.eclipse.jetty.io.ssl.SslHandshakeListener;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0},split={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2QueuedTlsRequestInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        Collection<Object[]> result = new ArrayList<>();
        for (String tls : new String[] { "TLSv1.2", "TLSv1.3" }) {
            for (boolean split : new boolean[] { false, true }) {
                for (boolean oneSlot : new boolean[] { false, true })
                    result.add(new Object[] { tls, split, oneSlot });
            }
        }

        return result;
    }

    private final String  version;
    private final boolean split;
    private final boolean oneSlot;

    public Http2QueuedTlsRequestInteropTest(String version, boolean split, boolean oneSlot) {
        this.version = version;
        this.split = split;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedPostResumesAfterAuthenticationAndSupportsASuccessor() throws Exception {
        try (Exchange exchange = new Exchange("localhost")) {
            exchange.assertHeld();
            exchange.releaseHandshake.countDown();
            assertEquals("200:" + digest(exchange.payload), exchange.responses.poll(5, TimeUnit.SECONDS));
            exchange.sent.get(5, TimeUnit.SECONDS);

            assertEquals(version + ":h2", exchange.negotiated.get(5, TimeUnit.SECONDS));
            assertEquals(1, exchange.requestBody.refCnt());
            FullHttpRequest probe = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/probe").streamId(3);
            probe.scheme("https");
            probe.addHeader(HttpHeaderNames.HOST, "localhost");
            exchange.application.get(5, TimeUnit.SECONDS).sendData(probe).get(5, TimeUnit.SECONDS);

            assertEquals("200:probe", exchange.responses.poll(5, TimeUnit.SECONDS));
            assertEquals(2, exchange.requests.get());
            assertFalse(exchange.channel.isClose());
            assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void identityFailureReleasesQueuedBodyWithoutHttpDispatch() throws Exception {
        try (Exchange exchange = new Exchange("wrong.example")) {
            exchange.assertHeld();
            exchange.releaseHandshake.countDown();
            Throwable failure = exchange.failed.get(5, TimeUnit.SECONDS);
            while (failure != null && !(failure instanceof SSLHandshakeException))
                failure = failure.getCause();
            assertNotNull(failure, "expected certificate identity rejection");
            exchange.closed.get(5, TimeUnit.SECONDS);

            assertTrue(waitUntil(() -> exchange.requestBody.refCnt() == 1, 5000));
            assertEquals(0, exchange.requests.get());
            assertTrue(exchange.responses.isEmpty());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeBeforeHandshakeReleasesQueuedBodyWithoutHttpDispatch() throws Exception {
        try (Exchange exchange = new Exchange("localhost")) {
            exchange.assertHeld();
            exchange.channel.closeNow();
            exchange.closed.get(5, TimeUnit.SECONDS);

            assertTrue(waitUntil(() -> exchange.requestBody.refCnt() == 1, 5000));
            assertTrue(exchange.responses.isEmpty());
            assertEquals(0, exchange.requests.get());
        }
    }

    private static String digest(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private final class Exchange implements AutoCloseable {
        private final NetManager                      manager          = new NetManager();
        private final Server                          server           = new Server();
        private final CountDownLatch                  handshakeEntered = new CountDownLatch(1);
        private final CountDownLatch                  releaseHandshake = new CountDownLatch(1);
        private final CompletableFuture<String>       negotiated       = new CompletableFuture<>();
        private final CompletableFuture<ProtoContext> application      = new CompletableFuture<>();
        private final CompletableFuture<Throwable>    failed           = new CompletableFuture<>();
        private final CompletableFuture<Void>         closed           = new CompletableFuture<>();
        private final LinkedBlockingQueue<String>     responses        = new LinkedBlockingQueue<>();
        private final Queue<Throwable>                errors           = new ConcurrentLinkedQueue<>();
        private final AtomicInteger                   requests         = new AtomicInteger();
        private final byte[]                          payload          = new byte[32768];
        private       ByteBuf                         requestBody;
        private       Future<?>                       sent;
        private final NetChannel                      channel;

        private Exchange(String host) throws Exception {
            for (int i = 0; i < payload.length; i++)
                payload[i] = (byte) (i * 31 + i / 257);

            InteropTls tls = new InteropTls();
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(tls.serverContext);
            ssl.setIncludeProtocols(version);
            ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
            SslConnectionFactory encrypted = new SslConnectionFactory(ssl, alpn.getProtocol()) {
                @Override
                public Connection newConnection(Connector connector, EndPoint endpoint) {
                    handshakeEntered.countDown();
                    try {
                        if (!releaseHandshake.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("TLS test gate expired");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                    return super.newConnection(connector, endpoint);
                }
            };
            encrypted.addBean(new SslHandshakeListener() {
                @Override
                public void handshakeSucceeded(Event event) {
                    negotiated.complete(event.getSSLEngine().getSession().getProtocol() + ":" + event.getSSLEngine().getApplicationProtocol());
                }
            });

            ServerConnector connector = new ServerConnector(server, 1, 1, encrypted, alpn, new HTTP2ServerConnectionFactory(new HttpConfiguration()));
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            server.addConnector(connector);
            server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    requests.incrementAndGet();
                    assertEquals("HTTP/2.0", request.getProtocol());
                    byte[] body = request.getInputStream().readAllBytes();
                    if (StringUtils.equals(target, "/upload")) {
                        assertArrayEquals(payload, body);
                    } else {
                        assertEquals(0, body.length);
                    }
                    byte[] result = (StringUtils.equals(target, "/upload") ? digest(body) : "probe").getBytes(StandardCharsets.US_ASCII);
                    response.setStatus(200);
                    response.setContentLength(result.length);
                    response.getOutputStream().write(result);
                    base.setHandled(true);
                }
            });

            try {
                server.start();
                SslConfig config = tls.netaConfig(false, "h2");
                config.setProtocols(new String[] { version });
                config.setPeerHost(host);
                config.setEndpointAlgorithm("HTTPS");
                ProtoConfig limits = new ProtoConfig();
                if (oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                channel = manager.connectSync(new InetSocketAddress("127.0.0.1", connector.getLocalPort()), stack -> {
                    stack.getChannel().subscribe(event -> event.getError() != null, SubscribeMode.SYNC, event -> {
                        errors.add(event.getError());
                        failed.complete(event.getError());
                    });
                    stack.addLast("ssl", limits, new SslDuplex(config));
                    if (split) {
                        stack.addLastDecoder("frame-in", limits, new Http2FrameDecoder(false));
                        stack.addLastEncoder("frame-out", limits, new Http2FrameEncoder());
                    } else {
                        stack.addLast("frames", limits, new Http2FrameDuplex(false));
                    }
                    stack.addLast("objects", limits, new Http2ObjectDuplex(false));
                    stack.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
                    stack.addLastDecoder("application", limits, new ProtoHandler<FullHttpResponse, Object>() {
                        @Override
                        public void onActive(ProtoContext context) {
                            requestBody = ByteBuf.wrap(payload.clone());
                            requestBody.retain(); // Pin the lifetime independently of request ownership.
                            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/upload", requestBody).streamId(1);
                            request.scheme("https");
                            request.addHeader(HttpHeaderNames.HOST, "localhost");
                            request.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(payload.length));
                            sent = context.sendData(request);
                            application.complete(context);
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                FullHttpResponse response = src.takeMessage();
                                try {
                                    responses.add(response.status().code() + ":" + new String(response.content().asByteArray(), StandardCharsets.US_ASCII));
                                } finally {
                                    response.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }

                        @Override
                        public void onClose(ProtoContext context) {
                            closed.complete(null);
                        }
                    });
                }, TcpProvider.newConfig());
            } catch (Exception | Error failure) {
                close();
                throw failure;
            }
        }

        private void assertHeld() throws Exception {
            ProtoContext context = application.get(5, TimeUnit.SECONDS);
            assertTrue(handshakeEntered.await(5, TimeUnit.SECONDS));
            assertFalse(context.context(SslContext.class).isReady());
            assertNull(sent.getCause(), "initial send attempt failed");
            assertEquals(0, requests.get());
            assertTrue(responses.isEmpty());
        }

        @Override
        public void close() throws Exception {
            releaseHandshake.countDown();
            try {
                manager.shutdown();
            } finally {
                try {
                    server.stop();
                    server.join();
                } finally {
                    if (requestBody != null) {
                        requestBody.release();
                    }
                }
            }
        }
    }
}
