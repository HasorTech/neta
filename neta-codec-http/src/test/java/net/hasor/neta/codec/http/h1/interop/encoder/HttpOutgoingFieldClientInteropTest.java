/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.encoder;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.*;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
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

@ParameterizedClass(name = "h2={0},transport={1},staged={2},oneSlot={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpOutgoingFieldClientInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean h2 : new boolean[] { false, true }) {
            for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
                for (boolean staged : new boolean[] { false, true }) {
                    for (boolean oneSlot : new boolean[] { false, true })
                        result.add(new Object[] { h2, transport, staged, oneSlot });
                }
            }
        }

        return result;
    }

    private final boolean h2;
    private final String  transport;
    private final boolean staged;
    private final boolean oneSlot;

    public HttpOutgoingFieldClientInteropTest(boolean h2, String transport, boolean staged, boolean oneSlot) {
        this.h2 = h2;
        this.transport = transport;
        this.staged = staged;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidTrailerNeverCompletesAJettyRequest() throws Exception {
        exercise(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void duplicateSingletonNeverCompletesAJettyRequest() throws Exception {
        exercise(true);
    }

    private void exercise(boolean duplicate) throws Exception {
        InteropTls tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
        Server server = new Server();
        ConnectionFactory http = h2 ? (tls == null ? new HTTP2CServerConnectionFactory(new HttpConfiguration()) : new HTTP2ServerConnectionFactory(new HttpConfiguration())) : new HttpConnectionFactory();
        ServerConnector connector;
        if (tls == null) {
            connector = new ServerConnector(server, http);
        } else {
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(tls.serverContext);
            ssl.setIncludeProtocols(transport);
            ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory(h2 ? "h2" : "http/1.1");
            connector = new ServerConnector(server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, http);
        }
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        server.addConnector(connector);
        Queue<String> paths = new ConcurrentLinkedQueue<>();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        CompletableFuture<IOException> truncated = new CompletableFuture<>();
        server.setHandler(new AbstractHandler() {
            @Override
            public void handle(String target, Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                paths.add(target);
                try {
                    byte[] body = request.getInputStream().readAllBytes();
                    if (StringUtils.equals(target, "/bad")) {
                        errors.add(new AssertionError("Jetty completed the invalid request"));
                        truncated.complete(null);
                        return;
                    }

                    assertEquals(h2 ? "HTTP/2.0" : "HTTP/1.1", request.getProtocol());
                    assertEquals("text/plain", request.getContentType());
                    assertArrayEquals(new byte[] { 'a', 'b', 'c' }, body);
                    response.setStatus(200);
                    response.setContentLength(2);
                    response.getOutputStream().write(new byte[] { 'o', 'k' });
                } catch (IOException failure) {
                    if (StringUtils.equals(target, "/bad")) {
                        truncated.complete(failure);
                        throw failure;
                    } else {
                        errors.add(failure);
                    }
                } catch (Throwable failure) {
                    errors.add(failure);
                } finally {
                    base.setHandled(true);
                }
            }
        });
        NetManager manager = new NetManager();
        Map<SoChannel<?>, LinkedBlockingQueue<FullHttpResponse>> received = new ConcurrentHashMap<>();
        LinkedBlockingQueue<Http2ResetEvent> resets = new LinkedBlockingQueue<>();
        Queue<ByteBuf> bodies = new ConcurrentLinkedQueue<>();

        try {
            server.start();
            ProtoInitializer stack = ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                if (tls != null) {
                    SslConfig config = tls.netaConfig(false, h2 ? "h2" : "http/1.1");
                    config.setProtocols(new String[] { transport });
                    config.setPeerHost("localhost");
                    config.setEndpointAlgorithm("HTTPS");
                    ctx.addLast("tls", limits, new SslDuplex(config));
                }
                if (h2) {
                    ctx.addLast("frames", limits, new Http2FrameDuplex(false));
                    ctx.addLast("objects", limits, new Http2ObjectDuplex(false));
                } else {
                    ctx.addLast("http", limits, new HttpClientDuplex());
                }
                ctx.addLastDecoder("aggregate", limits, new HttpResponseAggregator());
                ctx.addLastDecoder("capture", limits, new ProtoHandler<FullHttpResponse, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, net.hasor.neta.channel.data.ProtoRcvQueue<FullHttpResponse> src, net.hasor.neta.channel.data.ProtoSndQueue<Object> dst) {
                        LinkedBlockingQueue<FullHttpResponse> responses = received.computeIfAbsent(context.getChannel(), key -> new LinkedBlockingQueue<>());
                        while (src.hasMore())
                            responses.add(src.takeMessage());

                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof Http2ResetEvent) {
                            resets.add((Http2ResetEvent) event.getData());
                        }
                        return true;
                    }
                });
            };
            InetSocketAddress address = new InetSocketAddress("127.0.0.1", connector.getLocalPort());
            NetChannel channel = connect(manager, address, stack, tls != null);
            exchange(channel, 1, "/before", received, bodies);
            Future<?> rejected;
            if (staged) {
                HttpRequest start = new DefaultHttpRequest(version(), HttpMethod.POST, "/bad").scheme(tls == null ? "http" : "https");
                start.streamId(3);
                channel.sendData(start).get(5, TimeUnit.SECONDS);
                DefaultHttpHeaders first = new DefaultHttpHeaders();
                first.streamId(3);
                first.addHeader("host", "localhost:" + connector.getLocalPort());
                first.addHeader("content-type", "text/plain");
                if (!h2) {
                    first.addHeader("transfer-encoding", "chunked");
                }
                channel.sendData(first).get(5, TimeUnit.SECONDS);
                DefaultLastHttpHeaders last = new DefaultLastHttpHeaders();
                last.streamId(3);
                if (duplicate) {
                    last.addHeader("CONTENT-TYPE", "text/plain");
                    rejected = channel.sendData(last);
                } else {
                    channel.sendData(last).get(5, TimeUnit.SECONDS);
                    ByteBuf body = ascii("abc");
                    bodies.add(body);
                    HttpContent content = new DefaultHttpContent(body);
                    content.streamId(3);
                    channel.sendData(content).get(5, TimeUnit.SECONDS);
                    DefaultTrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
                    trailers.streamId(3);
                    trailers.addHeader("Content-Type", "application/invalid");
                    rejected = channel.sendData(trailers);
                }
            } else {
                FullHttpRequest request = request(3, "/bad", bodies);
                if (duplicate) {
                    request.addHeader("CONTENT-TYPE", "text/plain");
                } else {
                    request.trailingHeaders().addHeader("Content-Type", "application/invalid");
                }
                rejected = channel.sendData(request);
            }
            if (h2) {
                rejected.get(5, TimeUnit.SECONDS);
                Http2ResetEvent reset = resets.poll(5, TimeUnit.SECONDS);
                assertNotNull(reset);
                assertEquals(3, reset.streamId());
                assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                assertFalse(reset.isRemote());
                assertFalse(channel.isClose());
            } else {
                ExecutionException failure = assertThrows(ExecutionException.class, () -> rejected.get(5, TimeUnit.SECONDS));
                assertInstanceOf(HttpProtocolException.class, failure.getCause(), failure.toString());
                assertTrue(channel.isClose());
                channel = connect(manager, address, stack, tls != null);
            }
            if (staged && !duplicate) {
                assertNotNull(truncated.get(5, TimeUnit.SECONDS), "Jetty must observe the truncated message before cleanup");
            }
            exchange(channel, 5, "/after", received, bodies);

            assertTrue(errors.isEmpty(), errors.toString());
            assertEquals(staged && !duplicate ? 3 : 2, paths.size());
            assertTrue(paths.contains("/before"));
            assertTrue(paths.contains("/after"));
            for (ByteBuf body : bodies)
                assertEquals(0, body.refCnt());
        } finally {
            try {
                manager.shutdown();
            } finally {
                server.stop();
            }
            for (LinkedBlockingQueue<FullHttpResponse> responses : received.values()) {
                FullHttpResponse response;
                while ((response = responses.poll()) != null)
                    response.release();
            }
            for (ByteBuf body : bodies)
                assertEquals(0, body.refCnt());
        }
    }

    private NetChannel connect(NetManager manager, InetSocketAddress address, ProtoInitializer stack, boolean secure) throws Exception {
        NetChannel channel = manager.connectSync(address, stack, TcpProvider.newConfig());
        if (secure) {
            assertTrue(waitUntil(() -> channel.findProtoContext(SslContext.class).isReady(), 5000));
            assertEquals(transport, channel.findProtoContext(SslContext.class).getProtocol());
            assertEquals(h2 ? "h2" : "http/1.1", channel.findProtoContext(SslContext.class).getApplicationProtocol());
        }
        return channel;
    }

    private void exchange(NetChannel channel, long stream, String path, Map<SoChannel<?>, LinkedBlockingQueue<FullHttpResponse>> received, Queue<ByteBuf> bodies) throws Exception {
        channel.sendData(request(stream, path, bodies)).get(5, TimeUnit.SECONDS);
        FullHttpResponse response = received.computeIfAbsent(channel, key -> new LinkedBlockingQueue<>()).poll(5, TimeUnit.SECONDS);
        assertNotNull(response);
        try {
            assertEquals(200, response.status().code());
            assertEquals("ok", utf8(response.content()));
        } finally {
            response.release();
        }
    }

    private FullHttpRequest request(long stream, String path, Queue<ByteBuf> bodies) {
        ByteBuf body = ascii("abc");
        bodies.add(body);
        FullHttpRequest request = new DefaultFullHttpRequest(version(), HttpMethod.POST, path, body).scheme(StringUtils.equals(transport, "TCP") ? "http" : "https");
        request.streamId(stream);
        request.addHeader("host", "localhost");
        request.addHeader("content-type", "text/plain");
        request.addHeader("content-length", "3");
        return request;
    }

    private HttpVersion version() {
        return h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
    }
}
