/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.aggregation;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.*;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "version={0}, tls={1}, oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpExpectationClientInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            for (boolean secure : new boolean[] { false, true }) {
                for (boolean oneSlot : new boolean[] { false, true }) {
                    result.add(new Object[] { version, secure, oneSlot });
                }
            }
        }

        return result;
    }

    private final HttpVersion version;
    private final boolean     secure;
    private final boolean     oneSlot;

    public HttpExpectationClientInteropTest(HttpVersion version, boolean secure, boolean oneSlot) {
        this.version = version;
        this.secure = secure;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyFullExpectationNeverBecomesAJettyRequest() throws Exception {
        for (boolean length : new boolean[] { false, true }) {
            try (Peer peer = new Peer()) {
                peer.send(peer.full("/before", "", 1));
                peer.response(200, "");
                FullHttpRequest invalid = peer.full("/invalid", "", 3);
                invalid.setHeader(HttpHeaderNames.EXPECT, "100-Continue");
                if (!length) {
                    invalid.removeHeader(HttpHeaderNames.CONTENT_LENGTH);
                }
                peer.reject(3, invalid);
                if (peer.http2) {
                    peer.send(peer.full("/after", "", 5));
                    peer.response(200, "");
                    assertEquals(List.of("/before", "/after"), new ArrayList<>(peer.completed));
                } else {
                    assertTrue(peer.channel.isClose());
                    peer.channel.close().get(5, TimeUnit.SECONDS);
                    assertEquals(List.of("/before"), new ArrayList<>(peer.completed));
                }

                assertFalse(peer.started.contains("/invalid"));
                assertEquals(1, peer.remotePorts.size());
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyContinueAllowsStagedUploadAndPersistentReuse() throws Exception {
        try (Peer peer = new Peer()) {
            peer.send(peer.start("/upload", 1), peer.uploadHeaders(1));
            if (version != HttpVersion.HTTP_1_0) {
                peer.response(100, "");
            }
            peer.send(peer.content(false, "", 1), peer.content(false, "a", 1), peer.content(true, "bc", 1));
            peer.response(200, "abc");
            peer.send(peer.full("/after", "", 3));
            peer.response(200, "");

            assertEquals(List.of("/upload", "/after"), new ArrayList<>(peer.completed));
            assertEquals(1, peer.remotePorts.size());
            assertTrue(peer.resets.isEmpty());
            assertFalse(peer.channel.isClose());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outboundAggregationDoesNotAnswerItsOwnExpectation() throws Exception {
        try (Peer peer = new Peer(true)) {
            peer.send(peer.start("/upload", 1), peer.uploadHeaders(1));
            assertTrue(peer.responses.isEmpty());
            assertTrue(peer.started.isEmpty());
            peer.send(peer.content(false, "a", 1), peer.content(true, "bc", 1));
            FullHttpResponse response = peer.responses.poll(5, TimeUnit.SECONDS);
            assertNotNull(response, "server=" + peer.serverErrors + "; client=" + peer.clientErrors);
            if (response.status().code() == 100) {
                try {
                    assertNotEquals(HttpVersion.HTTP_1_0, version);
                    assertEquals(0, response.content().readableBytes());
                } finally {
                    response.release();
                }
                peer.response(200, "abc");
            } else {
                try {
                    assertEquals(200, response.status().code());
                    assertEquals("abc", utf8(response.content()));
                } finally {
                    response.release();
                }
            }
            peer.send(peer.full("/after", "", 3));
            peer.response(200, "");

            assertEquals(List.of("/upload", "/after"), new ArrayList<>(peer.completed));
            assertEquals(1, peer.remotePorts.size());
            assertTrue(peer.resets.isEmpty());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unfinishedExpectedUploadCannotSucceedAtJetty() throws Exception {
        try (Peer peer = new Peer()) {
            peer.send(peer.full("/before", "", 1));
            peer.response(200, "");
            peer.send(peer.start("/aborted", 3), peer.uploadHeaders(3));
            if (version != HttpVersion.HTTP_1_0) {
                peer.response(100, "");
            } else {
                assertTrue(peer.uploadStarted.await(5, TimeUnit.SECONDS));
            }
            peer.reject(3, peer.content(true, "", 3));
            assertTrue(peer.aborted.await(5, TimeUnit.SECONDS), "Jetty never observed the incomplete upload's cancellation");
            if (peer.http2) {
                peer.send(peer.full("/after", "", 5));
                peer.response(200, "");
                assertEquals(List.of("/before", "/after"), new ArrayList<>(peer.completed));
            } else {
                assertTrue(peer.channel.isClose());
                assertEquals(List.of("/before"), new ArrayList<>(peer.completed));
            }
            assertFalse(peer.completed.contains("/aborted"));
        }
    }

    private final class Peer implements AutoCloseable {
        private final boolean                               http2         = version == HttpVersion.HTTP_2_0;
        private final Server                                server        = new Server();
        private final NetManager                            manager       = new NetManager();
        private final Queue<String>                         started       = new ConcurrentLinkedQueue<>();
        private final Queue<String>                         completed     = new ConcurrentLinkedQueue<>();
        private final Set<Integer>                          remotePorts   = ConcurrentHashMap.newKeySet();
        private final Queue<Throwable>                      serverErrors  = new ConcurrentLinkedQueue<>();
        private final Queue<Throwable>                      clientErrors  = new ConcurrentLinkedQueue<>();
        private final LinkedBlockingQueue<FullHttpResponse> responses     = new LinkedBlockingQueue<>();
        private final LinkedBlockingQueue<Long>             resets        = new LinkedBlockingQueue<>();
        private final CountDownLatch                        uploadStarted = new CountDownLatch(1);
        private final CountDownLatch                        aborted       = new CountDownLatch(1);
        private final NetChannel                            channel;
        private final int                                   port;

        private Peer() throws Exception {
            this(false);
        }

        private Peer(boolean aggregateOutbound) throws Exception {
            InteropTls tls = secure ? new InteropTls() : null;
            HttpConfiguration configuration = new HttpConfiguration();
            configuration.setDelayDispatchUntilContent(false);
            ConnectionFactory http = this.http2 ? secure ? new HTTP2ServerConnectionFactory(configuration) : new HTTP2CServerConnectionFactory(configuration) : new HttpConnectionFactory(configuration);
            ServerConnector connector;
            if (tls == null) {
                connector = new ServerConnector(this.server, http);
            } else {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls.serverContext);
                if (this.http2) {
                    ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                    connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, http);
                } else {
                    connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, http.getProtocol()), http);
                }
            }
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            this.server.addConnector(connector);
            this.server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    try {
                        started.add(target);
                        remotePorts.add(request.getRemotePort());
                        assertEquals(version.toString(), request.getProtocol());
                        if (StringUtils.equals(target, "/aborted")) {
                            uploadStarted.countDown();
                        }
                        byte[] content = request.getInputStream().readAllBytes();
                        completed.add(target);
                        response.setStatus(200);
                        response.setContentLength(content.length);
                        response.getOutputStream().write(content);
                    } catch (IOException failure) {
                        if (StringUtils.equals(target, "/aborted")) {
                            aborted.countDown();
                        } else {
                            serverErrors.add(failure);
                        }
                    } catch (Throwable failure) {
                        serverErrors.add(failure);
                        response.setStatus(500);
                    } finally {
                        base.setHandled(true);
                    }
                }
            });

            try {
                this.server.start();
                this.port = connector.getLocalPort();

                this.channel = this.manager.connectSync(new InetSocketAddress("localhost", this.port), ctx -> {
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    if (tls != null) {
                        SslConfig ssl = tls.netaConfig(false, this.http2 ? "h2" : "http/1.1");
                        ssl.setPeerHost("localhost");
                        ssl.setEndpointAlgorithm("HTTPS");
                        ctx.addLast("tls", limits, new SslDuplex(ssl));
                    }
                    if (this.http2) {
                        ctx.addLast("frames", limits, new Http2FrameDuplex(false));
                        ctx.addLast("http", limits, new Http2ObjectDuplex(false));
                    } else {
                        ctx.addLast("http", limits, new HttpClientDuplex());
                    }
                    if (aggregateOutbound) {
                        ctx.addLast("aggregate", limits, new HttpClientDuplexAggregator());
                    } else {
                        ctx.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
                    }
                    ctx.addLastDecoder("capture", limits, new ProtoHandler<HttpObject, Object>() {
                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event) {
                            if (event.getData() instanceof Http2ResetEvent reset) {
                                resets.add(reset.streamId());
                            }
                            return true;
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                if (secure && http2) {
                                    assertEquals("h2", context.context(SslContext.class).getApplicationProtocol());
                                }
                                HttpObject message = src.takeMessage();
                                assertInstanceOf(FullHttpResponse.class, message, message.getClass().getName());
                                responses.add((FullHttpResponse) message);
                            }
                            return ProtoStatus.Next;
                        }
                    });
                    ctx.getChannel().subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> clientErrors.add(p.getError()));
                }, TcpProvider.newConfig());
            } catch (Exception | Error failure) {
                this.manager.shutdown();
                this.server.stop();
                throw failure;
            }
        }

        private FullHttpRequest full(String target, String content, long stream) {
            FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.POST, target, ascii(content));
            request.scheme(secure ? "https" : "http");
            request.setHeader(HttpHeaderNames.HOST, "localhost:" + this.port);
            request.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(content.length()));
            if (!this.http2) {
                request.setHeader(HttpHeaderNames.CONNECTION, "keep-alive");
            }
            request.streamId(this.http2 ? stream : 0);
            return request;
        }

        private HttpObject start(String target, long stream) {
            return new DefaultHttpRequest(version, HttpMethod.POST, target).scheme(secure ? "https" : "http").streamId(this.http2 ? stream : 0);
        }

        private HttpObject uploadHeaders(long stream) {
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.setHeader(HttpHeaderNames.HOST, "localhost:" + this.port);
            headers.setHeader(HttpHeaderNames.EXPECT, "100-continue");
            if (version == HttpVersion.HTTP_1_0) {
                headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
            } else if (version == HttpVersion.HTTP_1_1) {
                headers.setHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
            }
            if (!this.http2) {
                headers.setHeader(HttpHeaderNames.CONNECTION, "keep-alive");
            }
            return headers.streamId(this.http2 ? stream : 0);
        }

        private HttpObject content(boolean last, String body, long stream) {
            HttpContent content = last ? new DefaultLastHttpContent(ascii(body)) : new DefaultHttpContent(ascii(body));
            return content.streamId(this.http2 ? stream : 0);
        }

        private void send(HttpObject... messages) throws Exception {
            for (HttpObject message : messages) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (true) {
                    try {
                        this.channel.sendData(message).get(5, TimeUnit.SECONDS);
                        break;
                    } catch (ExecutionException failure) {
                        // Admission failure leaves the object with this single producer.
                        if (!(failure.getCause() instanceof ProtoFullException) || System.nanoTime() >= deadline) {
                            throw failure;
                        }

                        this.channel.flush().get(5, TimeUnit.SECONDS);
                        Thread.sleep(1);
                    }
                }
            }
        }

        private void response(int status, String content) throws Exception {
            FullHttpResponse response = this.responses.poll(5, TimeUnit.SECONDS);
            assertNotNull(response, "server=" + this.serverErrors + "; client=" + this.clientErrors);
            try {
                assertEquals(status, response.status().code());
                assertEquals(content, utf8(response.content()));
            } finally {
                response.release();
            }
        }

        private void reject(long stream, HttpObject message) throws Exception {
            Throwable failure = null;
            try {
                this.send(message);
            } catch (ExecutionException e) {
                failure = e.getCause();
            }
            if (this.http2) {
                assertEquals(Long.valueOf(stream), this.resets.poll(5, TimeUnit.SECONDS));
                assertFalse(this.channel.isClose());
            } else {
                assertTrue(waitUntil(this.channel::isClose, 5000), "encoder did not close the rejected request");
                this.channel.close().get(5, TimeUnit.SECONDS);
                assertTrue(failure instanceof HttpProtocolException || this.clientErrors.stream().anyMatch(HttpProtocolException.class::isInstance), "missing protocol rejection: " + failure + " / " + this.clientErrors);
                for (Throwable error : this.clientErrors) {
                    assertInstanceOf(HttpProtocolException.class, error, error.toString());
                }
                this.clientErrors.clear();
                assertTrue(this.channel.isClose());
            }
        }

        @Override
        public void close() throws Exception {
            try {
                this.channel.close().get(5, TimeUnit.SECONDS);
            } finally {
                this.manager.shutdown();
                this.server.stop();
                free(drainQueue(this.responses));
            }
            assertTrue(this.serverErrors.isEmpty(), this.serverErrors.toString());
            if (!this.clientErrors.isEmpty()) {
                throw new AssertionError("unexpected client failure", this.clientErrors.peek());
            }
        }
    }
}
