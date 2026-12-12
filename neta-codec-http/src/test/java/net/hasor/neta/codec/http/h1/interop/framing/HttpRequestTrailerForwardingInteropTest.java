/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.framing;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.function.BiConsumer;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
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
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.util.InputStreamContentProvider;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.frames.DataFrame;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.frames.ResetFrame;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "destinationH2={0},transport={1},oneSlot={2},sourceH2={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpRequestTrailerForwardingInteropTest extends AbstractHttpTest {
    private static final String CONDITIONAL_PATH = "x-conditional";
    private static final String CURRENT_TAG      = "\"current,revision\"";
    private static final String STALE_TAG        = "\"other,revision\"";

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean h2 : new boolean[] { false, true }) {
            for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
                for (boolean oneSlot : new boolean[] { false, true }) {
                    for (boolean sourceH2 : new boolean[] { false, true })
                        result.add(new Object[] { h2, transport, oneSlot, sourceH2 });
                }
            }
        }

        return result;
    }

    private final boolean h2;
    private final String  transport;
    private final boolean oneSlot;
    private final boolean sourceH2;

    public HttpRequestTrailerForwardingInteropTest(boolean h2, String transport, boolean oneSlot, boolean sourceH2) {
        this.h2 = h2;
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.sourceH2 = sourceH2;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedRequestTrailersSurviveSameAndCrossVersionForwarding() throws Exception {
        try (Relay relay = new Relay()) {
            for (String field : new String[] { "content-digest", "repr-digest", "x-audit" })
                relay.exchange(field);
            assertTrue(relay.errors.isEmpty(), relay.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedAcceptCannotBeForwardedAsATrailer() throws Exception {
        try (Relay relay = new Relay()) {
            relay.exchange("accept", true);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedViaCannotBeForwardedAsATrailer() throws Exception {
        try (Relay relay = new Relay()) {
            relay.exchange("via", true);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedCookieStaysSeparateAndCannotBeForwardedAsATrailer() throws Exception {
        try (Relay relay = new Relay()) {
            relay.exchange("cookie", true);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void originStillEvaluatesTheForwardedConditions() throws Exception {
        try (Relay relay = new Relay()) {
            relay.exchange(CONDITIONAL_PATH);
            relay.exchange("x-audit");
            assertTrue(relay.errors.isEmpty(), relay.errors.toString());
        }
    }

    private final class Relay implements AutoCloseable {
        final InteropTls                            tls       = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
        final NetManager                            manager   = new NetManager();
        final Server                                origin    = new Server();
        final Queue<Throwable>                      errors    = new ConcurrentLinkedQueue<>();
        final LinkedBlockingQueue<FullHttpRequest>  requests  = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<FullHttpResponse> responses = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<String>           observed  = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Http2ResetEvent>  resets    = new LinkedBlockingQueue<>();
        final HttpClient                            client;
        final HTTP2Client                           h2Client  = new HTTP2Client();
        Session h2Session;
        final    NetChannel upstream;
        final    int        originPort;
        final    int        relayPort;
        volatile NetChannel downstream;
        long nextStream = 1;

        private Relay() throws Exception {
            SslContextFactory.Client clientTls = new SslContextFactory.Client();
            if (tls != null) {
                clientTls.setSslContext(tls.clientContext);
                clientTls.setIncludeProtocols(transport);
                clientTls.setEndpointIdentificationAlgorithm("HTTPS");
            }
            client = new HttpClient(clientTls);
            client.setConnectTimeout(5000);
            try {
                String protocol = h2 ? "h2" : "http/1.1";
                ConnectionFactory http = h2 ? tls == null ? new HTTP2CServerConnectionFactory(new HttpConfiguration()) : new HTTP2ServerConnectionFactory(new HttpConfiguration()) : new HttpConnectionFactory();
                ServerConnector connector;
                if (tls == null) {
                    connector = new ServerConnector(origin, http);
                } else {
                    SslContextFactory.Server ssl = new SslContextFactory.Server();
                    ssl.setSslContext(tls.serverContext);
                    ssl.setIncludeProtocols(transport);
                    if (h2) {
                        ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory(protocol);
                        connector = new ServerConnector(origin, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, http);
                    } else {
                        connector = new ServerConnector(origin, new SslConnectionFactory(ssl, protocol), http);
                    }
                }
                connector.setHost("127.0.0.1");
                connector.setPort(0);
                origin.addConnector(connector);
                origin.setHandler(new AbstractHandler() {
                    @Override
                    public void handle(String target, Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                        try {
                            assertEquals(h2 ? "HTTP/2.0" : "HTTP/1.1", request.getProtocol());
                            assertEquals("POST", request.getMethod());
                            assertEquals("abc", new String(request.getInputStream().readAllBytes(), StandardCharsets.US_ASCII));
                            assertEquals("initial", request.getHeader("x-shared"));
                            assertEquals("text/plain", request.getHeader("content-type"));
                            String field = target.substring(1);
                            assertNull(request.getHeader(field));
                            HttpFields trailers = base.getTrailers();
                            assertNotNull(trailers);
                            assertEquals(List.of("first", "second"), trailers.getValuesList("x-shared"));
                            assertEquals(trailerValue(field), trailers.get(field));
                            observed.add(field);
                            int result = 200;
                            if (StringUtils.equals(CONDITIONAL_PATH, field)) {
                                conditionalHeaders((name, value) -> assertEquals(value, request.getHeader(name), name));
                                if (!StringUtils.equals(CURRENT_TAG, request.getHeader("If-Match"))) {
                                    result = 412;
                                }
                            }
                            response.setStatus(result);
                            response.getOutputStream().write(new byte[] { 'o', 'k' });
                        } catch (Throwable failure) {
                            errors.add(failure);
                            response.setStatus(500);
                        } finally {
                            base.setHandled(true);
                        }
                    }
                });

                origin.start();
                originPort = connector.getLocalPort();
                upstream = manager.connectSync(new InetSocketAddress("localhost", originPort), ctx -> {
                    configure(ctx, false);
                    ctx.addLastDecoder("aggregate", limits(), new HttpResponseAggregator());
                    ctx.addLastDecoder("capture", limits(), new ProtoHandler<FullHttpResponse, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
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
                }, TcpProvider.newConfig());
                if (tls != null) {
                    assertTrue(waitUntil(() -> upstream.findProtoContext(SslContext.class).isReady(), 5000), "upstream TLS: " + errors);
                    assertEquals(transport, upstream.findProtoContext(SslContext.class).getProtocol());
                    if (h2) {
                        assertEquals("h2", upstream.findProtoContext(SslContext.class).getApplicationProtocol());
                    }
                }
                relayPort = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    downstream = (NetChannel) ctx.getChannel();
                    configure(ctx, true);
                    ctx.addLastDecoder("aggregate", limits(), new HttpRequestAggregator());
                    ctx.addLastDecoder("capture", limits(), (net.hasor.neta.channel.ProtoHandler<FullHttpRequest, Object>) (context, src, dst) -> {
                        while (src.hasMore())
                            requests.add(src.takeMessage());
                        return ProtoStatus.Next;
                    });
                }, TcpProvider.newConfig()).getListenPort();
                if (sourceH2) {
                    h2Client.setProtocols(List.of("h2"));
                    if (tls != null) {
                        h2Client.addBean(clientTls);
                    }
                    h2Client.start();
                    FuturePromise<Session> connected = new FuturePromise<>();
                    h2Client.connect(tls == null ? null : clientTls, new InetSocketAddress("localhost", relayPort), new Session.Listener.Adapter(), connected);
                    h2Session = connected.get(5, TimeUnit.SECONDS);
                } else {
                    client.start();
                }
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void exchange(String field) throws Exception {
            exchange(field, false);
        }

        private void exchange(String field, boolean rejected) throws Exception {
            CompletableFuture<Integer> completed = sendRequest(field);
            FullHttpRequest received = requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(received, "request missing: " + errors);
            ByteBuf body = received.content();
            long sourceStream = received.streamId();
            boolean transferred = false;

            try {
                assertFalse(received.isBad());
                assertEquals(sourceH2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, received.protocolVersion());
                assertEquals("abc", body.getString(0, body.readableBytes(), StandardCharsets.US_ASCII));
                assertEquals(List.of("initial"), received.getValues("x-shared"));
                assertNull(received.getString(field));
                assertEquals(List.of("first", "second"), received.trailingHeaders().getValues("x-shared"));
                assertEquals(trailerValue(field), received.trailingHeaders().getString(field));
                if (tls != null) {
                    assertEquals(transport, downstream.findProtoContext(SslContext.class).getProtocol());
                }
                // A relay rewrites destination authority and removes HTTP/1 connection framing for HTTP/2.
                received.setHeader("host", "localhost:" + originPort);
                received.scheme(tls == null ? "http" : "https");
                received.protocolVersion(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1);
                if (h2) {
                    received.removeHeader("transfer-encoding");
                    received.removeHeader("connection");
                }
                long destinationStream = nextStream;
                received.streamId(destinationStream);
                nextStream += 2;
                transferred = true;
                net.hasor.cobble.concurrent.future.Future<?> sent = upstream.sendData(received);
                if (rejected) {
                    if (h2) {
                        sent.get(5, TimeUnit.SECONDS);
                        Http2ResetEvent reset = resets.poll(5, TimeUnit.SECONDS);
                        assertNotNull(reset, "forbidden request trailer was not rejected: " + field + "; origin received " + observed);
                        assertEquals(destinationStream, reset.streamId());
                        assertFalse(reset.isRemote());
                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                        assertFalse(upstream.isClose());
                    } else {
                        ExecutionException failure = assertThrows(ExecutionException.class, () -> sent.get(5, TimeUnit.SECONDS), "forbidden request trailer was not rejected: " + field);
                        assertInstanceOf(HttpProtocolException.class, failure.getCause(), failure.toString());
                        upstream.close().get(5, TimeUnit.SECONDS);
                    }
                    assertTrue(observed.isEmpty(), "origin accepted forbidden trailer: " + observed);
                    assertTrue(waitUntil(() -> body.refCnt() == 0, 5000), "rejected request body not released");
                    FullHttpResponse denied = new DefaultFullHttpResponse(sourceH2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, HttpStatus.BAD_REQUEST, ByteBuf.EMPTY);
                    denied.streamId(sourceStream);
                    downstream.sendData(denied).get(5, TimeUnit.SECONDS);
                    assertEquals(Integer.valueOf(400), completed.get(5, TimeUnit.SECONDS));
                    for (Throwable error : errors)
                        assertInstanceOf(HttpProtocolException.class, error, error.toString());
                    errors.clear();
                    if (h2) {
                        exchange("x-audit");
                    }
                    return;
                }

                sent.get(5, TimeUnit.SECONDS);
                FullHttpResponse reply = responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(reply, "response missing: " + errors);
                HttpStatus originStatus;
                try {
                    assertFalse(reply.isBad());
                    originStatus = reply.status();
                    assertEquals(StringUtils.equals(CONDITIONAL_PATH, field) ? 412 : 200, reply.status().code());
                    assertEquals("ok", reply.content().getString(0, reply.content().readableBytes(), StandardCharsets.US_ASCII));
                    assertEquals(field, observed.poll(5, TimeUnit.SECONDS));
                } finally {
                    reply.release();
                }
                FullHttpResponse acknowledgment = new DefaultFullHttpResponse(sourceH2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, originStatus, ByteBuf.EMPTY);
                acknowledgment.streamId(sourceStream);
                downstream.sendData(acknowledgment).get(5, TimeUnit.SECONDS);

                assertEquals(Integer.valueOf(originStatus.code()), completed.get(5, TimeUnit.SECONDS));
                assertTrue(waitUntil(() -> body.refCnt() == 0, 5000), "request body not released");
            } finally {
                if (!transferred) {
                    received.release();
                }
            }
        }

        private CompletableFuture<Integer> sendRequest(String field) throws Exception {
            CompletableFuture<Integer> completed = new CompletableFuture<>();
            if (sourceH2) {
                HttpFields fields = new HttpFields();
                fields.add("x-shared", "initial");
                fields.add("content-type", "text/plain");
                fields.add("trailer", "x-shared, " + field);
                if (StringUtils.equals(CONDITIONAL_PATH, field)) {
                    conditionalHeaders(fields::add);
                }
                MetaData.Request metadata = new MetaData.Request("POST", new HttpURI((tls == null ? "http" : "https") + "://localhost:" + relayPort + "/" + field), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                FuturePromise<Stream> opened = new FuturePromise<>();
                h2Session.newStream(new HeadersFrame(metadata, null, false), opened, new Stream.Listener.Adapter() {
                    int status;

                    @Override
                    public void onHeaders(Stream stream, HeadersFrame frame) {
                        if (frame.getMetaData() instanceof MetaData.Response) {
                            status = ((MetaData.Response) frame.getMetaData()).getStatus();
                        }
                        if (frame.isEndStream()) {
                            completed.complete(status);
                        }
                    }

                    @Override
                    public void onData(Stream stream, DataFrame frame, Callback callback) {
                        callback.succeeded();
                        if (frame.isEndStream()) {
                            completed.complete(status);
                        }
                    }

                    @Override
                    public void onReset(Stream stream, ResetFrame frame) {
                        completed.completeExceptionally(new IOException("request reset: " + frame.getError()));
                    }
                });
                Stream stream = opened.get(5, TimeUnit.SECONDS);
                CompletableFuture<Void> content = new CompletableFuture<>();
                stream.data(new DataFrame(stream.getId(), ByteBuffer.wrap(new byte[] { 'a', 'b', 'c' }), false), Callback.from(() -> content.complete(null), content::completeExceptionally));
                content.get(5, TimeUnit.SECONDS);
                CompletableFuture<Void> trailers = new CompletableFuture<>();
                stream.headers(new HeadersFrame(stream.getId(), new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, trailerFields(field)), null, true), Callback.from(() -> trailers.complete(null), trailers::completeExceptionally));
                trailers.get(5, TimeUnit.SECONDS);
                return completed;
            }

            org.eclipse.jetty.client.HttpRequest request = (org.eclipse.jetty.client.HttpRequest) client.POST((tls == null ? "http" : "https") + "://localhost:" + relayPort + "/" + field);
            request.header("x-shared", "initial");
            request.header("content-type", "text/plain");
            request.header("trailer", "x-shared, " + field);
            if (StringUtils.equals(CONDITIONAL_PATH, field)) {
                conditionalHeaders(request::header);
            }
            request.content(new InputStreamContentProvider(new ByteArrayInputStream(new byte[] { 'a', 'b', 'c' })));
            request.trailers(() -> trailerFields(field));
            request.timeout(5, TimeUnit.SECONDS).send(result -> {
                if (result.isFailed()) {
                    completed.completeExceptionally(result.getFailure());
                } else {
                    completed.complete(result.getResponse().getStatus());
                }
            });
            return completed;
        }

        private ProtoConfig limits() {
            ProtoConfig config = new ProtoConfig();
            if (oneSlot) {
                config.setRcvSlotSize(1);
                config.setSndSlotSize(1);
            }
            return config;
        }

        private void configure(ProtoBuildContext context, boolean server) {
            boolean protocolH2 = server ? sourceH2 : h2;
            context.getChannel().subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> errors.add(p.getError()));
            if (tls != null) {
                SslConfig config = tls.netaConfig(server, protocolH2 ? "h2" : "http/1.1");
                config.setProtocols(new String[] { transport });
                if (!server) {
                    config.setPeerHost("localhost");
                    config.setEndpointAlgorithm("HTTPS");
                }
                context.addLast("tls", limits(), new SslDuplex(config));
            }
            if (protocolH2) {
                context.addLast("frames", limits(), new Http2FrameDuplex(server));
                context.addLast("objects", limits(), new Http2ObjectDuplex(server));
            } else {
                context.addLast("http", limits(), server ? new HttpServerDuplex() : new HttpClientDuplex());
            }
        }

        @Override
        public void close() throws Exception {
            try {
                try {
                    client.stop();
                } finally {
                    h2Client.stop();
                }
            } finally {
                try {
                    manager.shutdown();
                } finally {
                    FullHttpRequest request;
                    while ((request = requests.poll()) != null)
                        request.release();
                    FullHttpResponse response;
                    while ((response = responses.poll()) != null)
                        response.release();
                    origin.stop();
                    origin.join();
                }
            }
        }
    }

    private static HttpFields trailerFields(String field) {
        HttpFields fields = new HttpFields();
        fields.add("x-shared", "first");
        fields.add("x-shared", "second");
        fields.add(field, trailerValue(field));
        return fields;
    }

    private static void conditionalHeaders(BiConsumer<String, String> header) {
        header.accept("if-match", STALE_TAG);
        header.accept("if-none-match", "W/" + CURRENT_TAG);
        header.accept("if-unmodified-since", "Sun, 06 Nov 1994 08:49:37 GMT");
        header.accept("if-modified-since", "Sun, 06 Nov 1994 08:49:36 GMT");
    }

    private static String trailerValue(String field) {
        if (StringUtils.equals(field, "accept")) {
            return "text/plain";
        }
        if (StringUtils.equals(field, "via")) {
            return "1.1 upstream.test";
        }
        if (StringUtils.equals(field, "cookie")) {
            return "session=late";
        }

        return field.endsWith("digest") ? "sha-256=:ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=:" : "complete";
    }
}
