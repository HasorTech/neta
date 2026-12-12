/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2.message;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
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
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import okhttp3.*;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2TrailerInteropTest extends AbstractHttpTest {
    @Test
    public void okHttpReadsTrailingHeadersOverPriorKnowledgeTcp() throws Exception {
        assertOkHttpTrailers(false);
    }

    @Test
    public void okHttpReadsTrailingHeadersOverTlsWithH2Alpn() throws Exception {
        assertOkHttpTrailers(true);
    }

    private void assertOkHttpTrailers(boolean secure) throws Exception {
        assertOkHttpTrailers(secure, "POST", 200);
    }

    @Test
    public void okHttpReadsResetContentTrailersOverTcp() throws Exception {
        assertOkHttpTrailers(false, "GET", 205);
    }

    @Test
    public void okHttpReadsResetContentTrailersOverTls() throws Exception {
        assertOkHttpTrailers(true, "GET", 205);
    }

    @Test
    public void okHttpReadsHeadTrailersOverTcp() throws Exception {
        assertOkHttpTrailers(false, "HEAD", 200);
    }

    @Test
    public void okHttpReadsHeadTrailersOverTls() throws Exception {
        assertOkHttpTrailers(true, "HEAD", 200);
    }

    private void assertOkHttpTrailers(boolean secure, String method, int status) throws Exception {
        InteropTls tls = secure ? new InteropTls() : null;
        NetManager neta = new NetManager();
        Set<Long> connections = ConcurrentHashMap.newKeySet();
        Set<Long> streams = ConcurrentHashMap.newKeySet();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        Queue<Future<?>> sends = new ConcurrentLinkedQueue<>();
        OkHttpClient.Builder builder = new OkHttpClient.Builder().connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS);
        if (secure) {
            builder.sslSocketFactory(tls.clientContext.getSocketFactory(), tls.trustManager).protocols(List.of(Protocol.HTTP_2, Protocol.HTTP_1_1));
        } else {
            builder.protocols(List.of(Protocol.H2_PRIOR_KNOWLEDGE));
        }
        OkHttpClient client = builder.build();
        try {
            int port = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (secure) {
                    ctx.addLast("ssl", new SslDuplex(tls.netaConfig(true, "h2")));
                }

                ctx.addLast("frame", new Http2FrameDuplex(true));
                ctx.addLast("message", new Http2ObjectDuplex(true));
                ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                ctx.addLastDecoder("echo", new ProtoHandler<FullHttpRequest, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) throws Throwable {
                        while (src.hasMore()) {
                            FullHttpRequest request = src.takeMessage();
                            try {
                                assertEquals(HttpVersion.HTTP_2_0, request.protocolVersion());
                                assertFalse(request.isBad());
                                if (secure) {
                                    assertEquals("h2", context.context(SslContext.class).getApplicationProtocol());
                                }
                                connections.add(context.getChannel().getChannelId());
                                streams.add(request.streamId());
                                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status), request.content().copy());
                                response.streamId(request.streamId());
                                boolean staged = !StringUtils.equals(method, "POST") && streams.size() > 2;
                                boolean length = StringUtils.equals(method, "POST") || streams.size() % 2 == 0;
                                if (length) {
                                    response.addHeader(HttpHeaderNames.CONTENT_LENGTH, StringUtils.equals(method, "HEAD") ? "17" : Integer.toString(response.content().readableBytes()));
                                }
                                response.addHeader("x-shared", "initial");
                                response.trailingHeaders().addHeader("x-shared", "trailing");
                                response.trailingHeaders().addHeader("x-end", "complete");
                                if (staged) {
                                    DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                                    if (length) {
                                        headers.addHeader("content-length", response.getString("content-length"));
                                    }
                                    headers.addHeader("x-shared", "initial");
                                    sends.add(context.sendData(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status)).streamId(request.streamId())));
                                    sends.add(context.sendData(headers.streamId(request.streamId())));
                                    sends.add(context.sendData(new DefaultTrailerHttpHeaders().addHeader("x-shared", "trailing").addHeader("x-end", "complete").streamId(request.streamId())));
                                    sends.add(context.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(request.streamId())));
                                    response.release();
                                } else {
                                    sends.add(context.sendData(response));
                                }
                            } catch (Throwable e) {
                                errors.add(e);
                                throw e;
                            } finally {
                                request.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig()).getListenPort();
            for (String body : StringUtils.equals(method, "POST") ? new String[] { "", "abc", "third message", "b".repeat(262147) } : new String[] { "", "", "", "" }) {
                Request request = new Request.Builder().url((secure ? "https" : "http") + "://127.0.0.1:" + port + "/echo").method(method, StringUtils.equals(method, "POST") ? RequestBody.create(body, MediaType.get("text/plain")) : null).build();
                try (Response response = client.newCall(request).execute()) {
                    assertEquals(status, response.code(), errors.toString());
                    assertEquals(secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE, response.protocol());
                    assertEquals(secure, response.handshake() != null);
                    assertEquals(body, response.body().string());
                    assertEquals(List.of("initial"), response.headers("x-shared"));
                    assertNull(response.header("x-end"));
                    assertEquals("trailing", response.trailers().get("x-shared"));
                    assertEquals("complete", response.trailers().get("x-end"));
                }
            }
            for (Future<?> sent : sends) {
                sent.get(5, TimeUnit.SECONDS);
            }

            assertEquals(StringUtils.equals(method, "POST") ? 4 : 10, sends.size());
            assertTrue(errors.isEmpty(), errors.toString());
            assertEquals(1, connections.size());
            assertEquals(4, streams.size());
        } finally {
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            neta.shutdown();
        }
    }

    @Test
    public void netaClientExchangesTrailersWithJettyOverTcp() throws Exception {
        assertNetaClientTrailers(4096);
    }

    @Test
    public void netaClientRespectsJettyDisabledReceiveDictionary() throws Exception {
        assertNetaClientTrailers(0);
    }

    @Test
    public void netaClientStreamsLargeBodiesWithJettyOverTcp() throws Exception {
        assertNetaClientTrailers(4096, false, 1024, new String[] { "", "b".repeat(65536), "c".repeat(262147) });
    }

    @Test
    public void netaClientStreamsLargeBodiesWithJettyOverTls() throws Exception {
        assertNetaClientTrailers(4096, true, 1024, new String[] { "", "b".repeat(65536), "c".repeat(262147) });
    }

    private void assertNetaClientTrailers(int decoderTableCapacity) throws Exception {
        assertNetaClientTrailers(decoderTableCapacity, false, 65535, new String[] { "", "abc", "third message" });
    }

    private void assertNetaClientTrailers(int decoderTableCapacity, boolean secure, int initialWindow, String[] bodies) throws Exception {
        InteropTls tls = secure ? new InteropTls() : null;
        Server server = new Server();
        HTTP2ServerConnectionFactory h2 = secure ? new HTTP2ServerConnectionFactory(new HttpConfiguration()) : new HTTP2CServerConnectionFactory(new HttpConfiguration());
        h2.setMaxDecoderTableCapacity(decoderTableCapacity);
        h2.setInitialStreamRecvWindow(initialWindow);
        ServerConnector connector;
        if (secure) {
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(tls.serverContext);
            ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
            connector = new ServerConnector(server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, h2);
        } else {
            connector = new ServerConnector(server, h2);
        }
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        server.addConnector(connector);
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        Set<Integer> remotePorts = ConcurrentHashMap.newKeySet();
        AtomicInteger requests = new AtomicInteger();
        server.setHandler(new AbstractHandler() {
            @Override
            public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                try {
                    byte[] body = request.getInputStream().readAllBytes();
                    assertEquals("HTTP/2.0", request.getProtocol());
                    assertEquals("initial", request.getHeader("x-shared"));
                    assertNull(request.getHeader("x-end"));
                    assertNotNull(base.getTrailers());
                    assertEquals("trailing", base.getTrailers().get("x-shared"));
                    assertEquals("complete", base.getTrailers().get("x-end"));
                    remotePorts.add(request.getRemotePort());
                    requests.incrementAndGet();
                    response.setStatus(200);
                    response.setHeader("x-shared", "initial-response");
                    base.getResponse().setTrailers(() -> {
                        HttpFields fields = new HttpFields();
                        fields.add("x-shared", "trailing-response");
                        fields.add("x-end", "complete");
                        return fields;
                    });
                    response.getOutputStream().write(body);
                } catch (Throwable e) {
                    errors.add(e);
                    response.setStatus(500);
                } finally {
                    base.setHandled(true);
                }
            }
        });
        NetManager neta = new NetManager();
        BlockingQueue<FullHttpResponse> responses = new LinkedBlockingQueue<>();

        try {
            server.start();

            NetChannel channel = neta.connectSync(new InetSocketAddress("127.0.0.1", connector.getLocalPort()), ctx -> {
                if (secure) {
                    ctx.addLast("ssl", new SslDuplex(tls.netaConfig(false, "h2")));
                }

                ctx.addLast("frame", new Http2FrameDuplex(false));
                ctx.addLast("message", new Http2ObjectDuplex(false));
                ctx.addLast("aggregate", new HttpClientDuplexAggregator());
                ctx.addLastDecoder("capture", new ProtoHandler<FullHttpResponse, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            if (secure) {
                                assertEquals("h2", context.context(SslContext.class).getApplicationProtocol());
                            }
                            responses.add(src.takeMessage());
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            channel.subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> errors.add(payload.getError()));
            for (String body : bodies) {
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/echo", ascii(body));
                request.scheme("https");
                request.addHeader(HttpHeaderNames.HOST, "localhost:" + connector.getLocalPort());
                request.addHeader("x-shared", "initial");
                request.trailingHeaders().addHeader("x-shared", "trailing");
                request.trailingHeaders().addHeader("x-end", "complete");
                channel.sendData(request).get(5, TimeUnit.SECONDS);
                FullHttpResponse response = responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, "response missing: " + errors);
                try {
                    assertEquals(HttpStatus.OK, response.status(), errors.toString());
                    assertEquals(HttpVersion.HTTP_2_0, response.protocolVersion());
                    assertEquals(body, response.content().getString(0, response.content().readableBytes(), StandardCharsets.US_ASCII));
                    assertEquals(List.of("initial-response"), response.getValues("x-shared"));
                    assertNull(response.getString("x-end"));
                    assertEquals("trailing-response", response.trailingHeaders().getString("x-shared"));
                    assertEquals("complete", response.trailingHeaders().getString("x-end"));
                } finally {
                    response.release();
                }
            }

            assertEquals(bodies.length, requests.get());
            assertEquals(1, remotePorts.size());
            assertTrue(errors.isEmpty(), errors.toString());
        } finally {
            try {
                neta.shutdown();
                FullHttpResponse pending;
                while ((pending = responses.poll()) != null) {
                    pending.release();
                }
            } finally {
                server.stop();
                server.join();
            }
        }
    }
}
