/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h1.interop.framing;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import okhttp3.*;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.util.InputStreamContentProvider;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1TrailerInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean    secure;
    private final InteropTls tls;

    public Http1TrailerInteropTest(boolean secure) throws Exception {
        this.secure = secure;
        this.tls = secure ? new InteropTls() : null;
    }

    @Test
    public void netaClientAndJettyServerPreserveBothTrailerSections() throws Exception {
        Server server = new Server();
        ServerConnector connector;
        if (this.secure) {
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(this.tls.serverContext);
            connector = new ServerConnector(server, new SslConnectionFactory(ssl, "http/1.1"), new HttpConnectionFactory());
        } else {
            connector = new ServerConnector(server);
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
                    assertEquals("initial", request.getHeader("X-Shared"));
                    assertNull(request.getHeader("X-End"));
                    assertNotNull(base.getTrailers());
                    assertEquals("trailing", base.getTrailers().get("X-Shared"));
                    assertEquals("complete", base.getTrailers().get("X-End"));
                    remotePorts.add(request.getRemotePort());
                    requests.incrementAndGet();
                    response.setStatus(200);
                    response.setHeader("X-Shared", "initial-response");
                    response.setHeader("Trailer", "X-Shared, X-End");
                    base.getResponse().setTrailers(() -> jettyTrailers("trailing-response"));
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
                if (this.secure) {
                    ctx.addLast("ssl", new SslDuplex(this.tls.netaConfig(false, "http/1.1")));
                }

                ctx.addLast("http", new HttpClientDuplex());
                ctx.addLastDecoder("aggregate", new HttpResponseAggregator());
                ctx.addLastDecoder("capture", new ProtoHandler<FullHttpResponse, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            responses.add(src.takeMessage());
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            channel.subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> errors.add(payload.getError()));
            if (this.secure) {
                assertTrue(waitUntil(() -> channel.findProtoContext(SslContext.class).isReady(), 5000), "TLS handshake: " + errors);
            }
            for (String body : bodies()) {
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/echo", ascii(body));
                request.addHeader(HttpHeaderNames.HOST, "localhost:" + connector.getLocalPort());
                request.addHeader("X-Shared", "initial");
                request.trailingHeaders().addHeader("X-Shared", "trailing");
                request.trailingHeaders().addHeader("X-End", "complete");
                channel.sendData(request).get(5, TimeUnit.SECONDS);
                FullHttpResponse response = responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, "response missing: " + errors);
                try {
                    assertEquals(HttpStatus.OK, response.status(), errors.toString());
                    assertEquals(body, response.content().getString(0, response.content().readableBytes(), StandardCharsets.US_ASCII));
                    assertEquals(List.of("initial-response"), response.getValues("X-Shared"));
                    assertNull(response.getString("X-End"));
                    assertEquals("trailing-response", response.trailingHeaders().getString("X-Shared"));
                    assertEquals("complete", response.trailingHeaders().getString("X-End"));
                } finally {
                    response.release();
                }
            }

            assertEquals(3, requests.get());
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

    @Test
    public void jettyClientAndNetaServerPreserveBothTrailerSections() throws Exception {
        SslContextFactory.Client ssl = new SslContextFactory.Client();
        if (this.secure) {
            ssl.setSslContext(this.tls.clientContext);
        }
        HttpClient client = new HttpClient(ssl);
        client.setConnectTimeout(5000);
        try (NetaServer server = new NetaServer(true)) {
            try {
                client.start();
                for (String body : bodies()) {
                    org.eclipse.jetty.client.HttpRequest request = (org.eclipse.jetty.client.HttpRequest) client.POST(server.url());
                    request.header("X-Shared", "initial");
                    request.header("Trailer", "X-Shared, X-End");
                    request.content(new InputStreamContentProvider(new ByteArrayInputStream(body.getBytes(StandardCharsets.US_ASCII))));
                    request.trailers(() -> jettyTrailers("trailing"));
                    request.timeout(5, TimeUnit.SECONDS);
                    AtomicReference<HttpFields> trailing = new AtomicReference<>();
                    request.onResponseSuccess(response -> trailing.set(((org.eclipse.jetty.client.HttpResponse) response).getTrailers()));
                    ContentResponse response = request.send();
                    assertEquals(200, response.getStatus(), server.errors.toString());
                    assertEquals(body, response.getContentAsString());
                    assertEquals("initial-response", response.getHeaders().get("X-Shared"));
                    assertNull(response.getHeaders().get("X-End"));
                    assertNotNull(trailing.get());
                    assertEquals("trailing-response", trailing.get().get("X-Shared"));
                    assertEquals("complete", trailing.get().get("X-End"));
                }
                server.assertCompleted();
            } finally {
                client.stop();
            }
        }
    }

    @Test
    public void okHttpReadsNetaTrailersAcrossPersistentResponses() throws Exception {
        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS);
        if (this.secure) {
            builder.sslSocketFactory(this.tls.clientContext.getSocketFactory(), this.tls.trustManager);
        }
        OkHttpClient client = builder.build();
        try (NetaServer server = new NetaServer(false)) {
            try {
                for (String body : bodies()) {
                    Request request = new Request.Builder().url(server.url()).header("X-Shared", "initial").post(RequestBody.create(body, MediaType.get("text/plain"))).build();
                    try (Response response = client.newCall(request).execute()) {
                        assertEquals(200, response.code(), server.errors.toString());
                        assertEquals(body, response.body().string());
                        assertEquals(List.of("initial-response"), response.headers("X-Shared"));
                        assertNull(response.header("X-End"));
                        assertEquals("trailing-response", response.trailers().get("X-Shared"));
                        assertEquals("complete", response.trailers().get("X-End"));
                        assertEquals(secure, response.handshake() != null);
                    }
                }
                server.assertCompleted();
            } finally {
                client.connectionPool().evictAll();
                client.dispatcher().executorService().shutdownNow();
            }
        }
    }

    private static String[] bodies() {
        return new String[] { "", "abc", "a longer third message" };
    }

    private static HttpFields jettyTrailers(String shared) {
        HttpFields fields = new HttpFields();
        fields.add("X-Shared", shared);
        fields.add("X-End", "complete");
        return fields;
    }

    private final class NetaServer implements AutoCloseable {
        private final NetManager       neta        = new NetManager();
        private final Queue<Throwable> errors      = new ConcurrentLinkedQueue<>();
        private final Set<Long>        connections = ConcurrentHashMap.newKeySet();
        private final AtomicInteger    requests    = new AtomicInteger();
        private final NetListen        listener;

        private NetaServer(boolean requestTrailers) throws Exception {
            try {
                this.listener = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (secure) {
                        ctx.addLast("ssl", new SslDuplex(tls.netaConfig(true, "http/1.1")));
                    }

                    ctx.addLast("http", new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                    ctx.addLastDecoder("echo", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) throws Throwable {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    assertFalse(request.isBad());
                                    assertEquals(List.of("initial"), request.getValues("X-Shared"));
                                    assertNull(request.getString("X-End"));
                                    assertEquals(requestTrailers, request.hasTrailingHeaders());
                                    if (requestTrailers) {
                                        assertEquals("trailing", request.trailingHeaders().getString("X-Shared"));
                                        assertEquals("complete", request.trailingHeaders().getString("X-End"));
                                    }
                                    if (secure) {
                                        assertTrue(context.context(SslContext.class).isReady());
                                    }
                                    connections.add(context.getChannel().getChannelId());
                                    requests.incrementAndGet();
                                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, request.content().copy());
                                    response.addHeader("X-Shared", "initial-response");
                                    response.trailingHeaders().addHeader("X-Shared", "trailing-response");
                                    response.trailingHeaders().addHeader("X-End", "complete");
                                    context.sendData(response).onFailed(failed -> {
                                        errors.add(failed.getCause());
                                        context.getChannel().closeNow();
                                    });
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
                }, TcpProvider.newConfig());
            } catch (Exception e) {
                this.neta.shutdown();
                throw e;
            }
        }

        private String url() {
            return (secure ? "https" : "http") + "://127.0.0.1:" + this.listener.getListenPort() + "/echo";
        }

        private void assertCompleted() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertEquals(3, this.requests.get());
            assertEquals(1, this.connections.size());
        }

        @Override
        public void close() throws IOException {
            this.neta.shutdown();
        }
    }
}
