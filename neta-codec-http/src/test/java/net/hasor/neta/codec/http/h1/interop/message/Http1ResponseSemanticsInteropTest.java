/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.message;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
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
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.Response;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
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
public class Http1ResponseSemanticsInteropTest extends AbstractHttpTest {
    private static final String BODY   = "a representation that must not follow HEAD";
    private static final String LENGTH = Integer.toString(BODY.length());

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean    secure;
    private final InteropTls tls;

    public Http1ResponseSemanticsInteropTest(boolean secure) throws Exception {
        this.secure = secure;
        this.tls = secure ? new InteropTls() : null;
    }

    @Test
    public void netaClientReadsJettyHeadAndGetOnPersistentConnections() throws Exception {
        try (JettyServer server = new JettyServer()) {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                try (NetaClient client = new NetaClient(server.port())) {
                    for (HttpMethod method : new HttpMethod[] { HttpMethod.HEAD, HttpMethod.GET, HttpMethod.HEAD, HttpMethod.GET }) {
                        client.send(newRequest(version, method, server.port()));
                        FullHttpResponse response = client.response();
                        try {
                            assertEquals(200, response.status().code());
                            assertEquals(LENGTH, response.getString(HttpHeaderNames.CONTENT_LENGTH));
                            assertEquals(method.name(), response.getString("X-Method"));
                            assertEquals(method == HttpMethod.HEAD ? "" : BODY, content(response));
                        } finally {
                            response.release();
                        }
                    }
                    assertTrue(client.errors.isEmpty(), client.errors.toString());
                }
            }
            assertEquals(8, server.requests.get());
            assertEquals(2, server.remotePorts.size());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    @Test
    public void netaClientKeepsJettyContinueAssociatedWithThePost() throws Exception {
        try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.port())) {
            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
            fields.addHeader(HttpHeaderNames.HOST, "localhost:" + server.port());
            fields.addHeader(HttpHeaderNames.CONTENT_LENGTH, "4");
            fields.addHeader(HttpHeaderNames.EXPECT, "100-continue");
            client.send(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/body"), fields);
            FullHttpResponse provisional = client.response();
            try {
                assertEquals(100, provisional.status().code());
                assertNull(provisional.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("", content(provisional));
            } finally {
                provisional.release();
            }
            client.send(new DefaultLastHttpContent(ascii("data")));
            FullHttpResponse response = client.response();
            try {
                assertEquals(200, response.status().code());
                assertEquals("POST", response.getString("X-Method"));
                assertEquals(BODY, content(response));
            } finally {
                response.release();
            }
            client.send(newRequest(HttpVersion.HTTP_1_1, HttpMethod.HEAD, server.port()));
            FullHttpResponse head = client.response();
            try {
                assertEquals(200, head.status().code());
                assertEquals(LENGTH, head.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("", content(head));
            } finally {
                head.release();
            }

            assertEquals(2, server.requests.get());
            assertEquals(1, server.remotePorts.size());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
            assertTrue(client.errors.isEmpty(), client.errors.toString());
        }
    }

    @Test
    public void jettyClientReadsNetaBodylessResponsesForBothHttpVersions() throws Exception {
        for (org.eclipse.jetty.http.HttpVersion version : new org.eclipse.jetty.http.HttpVersion[] { org.eclipse.jetty.http.HttpVersion.HTTP_1_0, org.eclipse.jetty.http.HttpVersion.HTTP_1_1 }) {
            SslContextFactory.Client ssl = new SslContextFactory.Client();
            if (this.secure) {
                ssl.setSslContext(this.tls.clientContext);
            }
            HttpClient client = new HttpClient(ssl);
            client.setConnectTimeout(5000);
            try (NetaServer server = new NetaServer()) {
                try {
                    client.start();
                    for (String path : new String[] { "/head", "/get", "/204", "/get", "/304", "/get" }) {
                        String method = StringUtils.equals("/head", path) ? "HEAD" : "GET";
                        org.eclipse.jetty.client.api.Request request = client.newRequest(server.url() + path).version(version).method(method).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS);
                        if (StringUtils.equals(path, "/304")) {
                            request.header("If-None-Match", "\"test\"");
                        }
                        ContentResponse response = request.send();
                        int code = StringUtils.equals(path, "/204") ? 204 : StringUtils.equals(path, "/304") ? 304 : 200;
                        assertEquals(code, response.getStatus(), server.errors.toString());
                        assertEquals(code == 204 ? null : LENGTH, response.getHeaders().get("Content-Length"));
                        assertEquals(method, response.getHeaders().get("X-Method"));
                        assertEquals(StringUtils.equals(path, "/get") ? BODY : "", response.getContentAsString());
                    }
                    server.assertCompleted(6);
                } finally {
                    client.stop();
                }
            }
        }
    }

    @Test
    public void okHttpChecksNetaBodylessStatusesAndReusesTheConnection() throws Exception {
        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS);
        if (this.secure) {
            builder.sslSocketFactory(this.tls.clientContext.getSocketFactory(), this.tls.trustManager);
        }
        OkHttpClient client = builder.build();
        try (NetaServer server = new NetaServer()) {
            try {
                // OkHttp 4.12 promisesBody() treats a 304 Content-Length as payload; Jetty covers that legal metadata above.
                for (String path : new String[] { "/head", "/get", "/204", "/get", "/304-no-length", "/get" }) {
                    String method = StringUtils.equals("/head", path) ? "HEAD" : "GET";
                    Request.Builder request = new Request.Builder().url(server.url() + path).method(method, null);
                    if (StringUtils.equals(path, "/304-no-length")) {
                        request.header("If-None-Match", "\"test\"");
                    }
                    try (Response response = client.newCall(request.build()).execute()) {
                        int code = StringUtils.equals(path, "/204") ? 204 : StringUtils.equals(path, "/304-no-length") ? 304 : 200;
                        assertEquals(code, response.code(), server.errors.toString());
                        assertEquals(code == 200 ? LENGTH : null, response.header("Content-Length"));
                        assertEquals(StringUtils.equals(path, "/get") ? BODY : "", response.body().string());
                        assertEquals(method, response.header("X-Method"));
                        assertEquals(this.secure, response.handshake() != null);
                    }
                }
                server.assertCompleted(6);
            } finally {
                client.connectionPool().evictAll();
                client.dispatcher().executorService().shutdownNow();
            }
        }
    }

    private static FullHttpRequest newRequest(HttpVersion version, HttpMethod method, int port) {
        FullHttpRequest request = new DefaultFullHttpRequest(version, method, "/representation", ByteBuf.EMPTY);
        request.addHeader(HttpHeaderNames.HOST, "localhost:" + port);
        request.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
        return request;
    }

    private static String content(FullHttpResponse response) {
        ByteBuf content = response.content();
        return content.getString(0, content.readableBytes(), StandardCharsets.US_ASCII);
    }

    private final class JettyServer implements AutoCloseable {
        private final Server           server      = new Server();
        private final ServerConnector  connector;
        private final Queue<Throwable> errors      = new ConcurrentLinkedQueue<>();
        private final Set<Integer>     remotePorts = ConcurrentHashMap.newKeySet();
        private final AtomicInteger    requests    = new AtomicInteger();

        private JettyServer() throws Exception {
            if (secure) {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls.serverContext);
                this.connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, "http/1.1"), new HttpConnectionFactory());
            } else {
                this.connector = new ServerConnector(this.server);
            }
            this.connector.setHost("127.0.0.1");
            this.connector.setPort(0);
            this.server.addConnector(this.connector);
            this.server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    try {
                        if (StringUtils.equals(request.getMethod(), "POST")) {
                            assertEquals("data", new String(request.getInputStream().readAllBytes(), StandardCharsets.US_ASCII));
                        }
                        remotePorts.add(request.getRemotePort());
                        requests.incrementAndGet();
                        response.setStatus(200);
                        response.setHeader("X-Method", request.getMethod());
                        response.setContentLength(BODY.length());
                        response.getOutputStream().write(BODY.getBytes(StandardCharsets.US_ASCII));
                    } catch (Throwable e) {
                        errors.add(e);
                        response.setStatus(500);
                    } finally {
                        base.setHandled(true);
                    }
                }
            });

            try {
                this.server.start();
            } catch (Exception e) {
                this.server.stop();
                throw e;
            }
        }

        private int port() {
            return this.connector.getLocalPort();
        }

        @Override
        public void close() throws Exception {
            this.server.stop();
            this.server.join();
        }
    }

    private final class NetaClient implements AutoCloseable {
        private final NetManager                      neta      = new NetManager();
        private final Queue<Throwable>                errors    = new ConcurrentLinkedQueue<>();
        private final BlockingQueue<FullHttpResponse> responses = new LinkedBlockingQueue<>();
        private final NetChannel                      channel;

        private NetaClient(int port) throws Exception {
            try {
                this.channel = this.neta.connectSync(new InetSocketAddress("127.0.0.1", port), ctx -> {
                    if (secure) {
                        ctx.addLast("ssl", new SslDuplex(tls.netaConfig(false, "http/1.1")));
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
                this.channel.subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> this.errors.add(payload.getError()));
                if (secure) {
                    assertTrue(waitUntil(() -> this.channel.findProtoContext(SslContext.class).isReady(), 5000), "TLS handshake: " + this.errors);
                }
            } catch (Exception | AssertionError e) {
                this.neta.shutdown();
                throw e;
            }
        }

        private void send(HttpObject... objects) throws Exception {
            this.channel.sendData(objects).get(5, TimeUnit.SECONDS);
        }

        private FullHttpResponse response() throws InterruptedException {
            FullHttpResponse response = this.responses.poll(5, TimeUnit.SECONDS);
            assertNotNull(response, "response missing: " + this.errors);
            return response;
        }

        @Override
        public void close() throws IOException {
            this.neta.shutdown();
            FullHttpResponse response;
            while ((response = this.responses.poll()) != null) {
                response.release();
            }
        }
    }

    private final class NetaServer implements AutoCloseable {
        private final NetManager       neta        = new NetManager();
        private final Queue<Throwable> errors      = new ConcurrentLinkedQueue<>();
        private final Set<Long>        connections = ConcurrentHashMap.newKeySet();
        private final AtomicInteger    requests    = new AtomicInteger();
        private final NetListen        listener;

        private NetaServer() throws Exception {
            try {
                this.listener = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (secure) {
                        ctx.addLast("ssl", new SslDuplex(tls.netaConfig(true, "http/1.1")));
                    }

                    ctx.addLast("http", new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                    ctx.addLastDecoder("respond", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) throws Throwable {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    assertFalse(request.isBad());
                                    if (secure) {
                                        assertTrue(context.context(SslContext.class).isReady());
                                    }
                                    connections.add(context.getChannel().getChannelId());
                                    requests.incrementAndGet();
                                    boolean notModified = StringUtils.equals(request.uri(), "/304") || StringUtils.equals(request.uri(), "/304-no-length");
                                    if (notModified) {
                                        assertEquals("\"test\"", request.getString("If-None-Match"));
                                    }
                                    HttpStatus status = StringUtils.equals(request.uri(), "/204") ? HttpStatus.NO_CONTENT : notModified ? HttpStatus.NOT_MODIFIED : HttpStatus.OK;
                                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), status, ascii(BODY));
                                    if (!StringUtils.equals(request.uri(), "/304-no-length")) {
                                        response.addHeader(HttpHeaderNames.CONTENT_LENGTH, LENGTH);
                                    }
                                    response.addHeader("ETag", "\"test\"");
                                    response.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                                    response.addHeader("X-Method", request.method().name());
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
            return (secure ? "https" : "http") + "://127.0.0.1:" + this.listener.getListenPort();
        }

        private void assertCompleted(int expected) {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertEquals(expected, this.requests.get());
            assertEquals(1, this.connections.size());
        }

        @Override
        public void close() throws IOException {
            this.neta.shutdown();
        }
    }
}
