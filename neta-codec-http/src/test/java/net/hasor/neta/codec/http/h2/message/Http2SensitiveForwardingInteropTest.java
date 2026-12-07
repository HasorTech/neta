/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.*;
import org.eclipse.jetty.http.compression.NBitIntegerDecoder;
import org.eclipse.jetty.http.compression.NBitStringDecoder;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.frames.*;
import org.eclipse.jetty.http2.hpack.HpackContext;
import org.eclipse.jetty.http2.hpack.HpackDecoder;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},staged={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2SensitiveForwardingInteropTest extends AbstractHttpTest {
    private static final List<String> ALLOWED_METHODS     = List.of("GET, HEAD", "Report, M-SEARCH");
    private static final String       CREDENTIALS         = "Bearer example.token";
    private static final List<String> CHALLENGES          = List.of("Basic realm=\"client, example\"", "Bearer realm=\"other\"");
    private static final List<String> AUTHENTICATION_INFO = List.of("nextnonce=\"nonce,one\", qop=auth", "rspauth=\"abcdabcdabcdabcdabcdabcdabcdabcd\", cnonce=\"example\", nc=00000001");

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean staged : new boolean[] { false, true })
                    result.add(new Object[] { transport, oneSlot, staged });
            }
        }

        return result;
    }

    private final String  transport;
    private final boolean oneSlot;
    private final boolean staged;

    public Http2SensitiveForwardingInteropTest(String transport, boolean oneSlot, boolean staged) {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.staged = staged;
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialFieldsPreserveSensitivityInBothDirections() throws Exception {
        exercise(false, false, false);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void authenticationFieldsSurviveBothConnectionsAndPreserveNeverIndexed() throws Exception {
        try (Bridge bridge = new Bridge()) {
            for (boolean sensitive : new boolean[] { true, false, true }) {
                bridge.exchange(sensitive, false, false, false, false, null, null, 401);
            }
            bridge.healthy();
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void allowPreservesMethodSpellingAndOrderAcrossBothConnections() throws Exception {
        try (Bridge bridge = new Bridge()) {
            bridge.exchange(false, false, false, false, false, null, null, 405);
            bridge.exchange(false, false, false, false);
            bridge.healthy();
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void trailerFieldsPreserveSensitivityInBothDirections() throws Exception {
        exercise(true, false, false);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void controlDataPreservesSensitivityInBothDirections() throws Exception {
        exercise(false, true, false);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void informationalResponseDoesNotTaintTheFinalResponse() throws Exception {
        exercise(false, true, true);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pushPromisesPreserveFieldsAndControlDataAfterCopyAndRemapping() throws Exception {
        try (Bridge bridge = new Bridge()) {
            for (boolean controls : new boolean[] { false, true }) {
                for (boolean sensitive : new boolean[] { true, false, true, true, false }) {
                    bridge.exchange(sensitive, false, controls, false, true);
                }
            }
            bridge.healthy();
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ordinaryProxyFieldsCannotRewriteRequestScheme() throws Exception {
        try (Bridge bridge = new Bridge()) {
            // Jetty 9.4 rejects schemes outside HttpScheme; the codec unit matrix also covers web+demo.
            for (String scheme : new String[] { "http", "https", "ws" }) {
                for (String proxy : new String[] { "https", "http", "", "https, http", null }) {
                    for (boolean sensitive : new boolean[] { false, true }) {
                        bridge.exchange(sensitive, false, true, false, false, scheme, proxy);
                    }
                }
            }
            bridge.healthy();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void maxForwardsResolvesAtTheRelayOrReachesTheOrigin() throws Exception {
        try (Bridge bridge = new Bridge()) {
            for (String method : List.of("OPTIONS", "TRACE")) {
                bridge.exchangeHopBudget(method, "000", null);
                bridge.exchangeHopBudget(method, "1", "0");
                bridge.exchangeHopBudget(method, "2", "1");
                bridge.exchangeHopBudget(method, "18446744073709551616", "3");
                bridge.exchangeHopBudget(method, null, null);
            }

            bridge.exchange(false, false, false, false);
            bridge.healthy();
        }
    }

    private void exercise(boolean trailers, boolean controls, boolean information) throws Exception {
        try (Bridge bridge = new Bridge()) {
            for (boolean sensitive : new boolean[] { true, false, true, true, false }) {
                bridge.exchange(sensitive, trailers, controls, information);
            }
            bridge.healthy();
        }
    }

    private static final class Literal extends PreEncodedHttpField {
        final byte[]        name;
        final byte[]        value;
        final boolean       sensitive;
        final AtomicInteger writes = new AtomicInteger();

        private Literal(String name, String value, boolean sensitive) {
            super("x-wire-placeholder", value);
            this.name = name.getBytes(StandardCharsets.US_ASCII);
            this.value = value.getBytes(StandardCharsets.US_ASCII);
            this.sensitive = sensitive;
            assertTrue(this.name.length < 127 && this.value.length < 127);
        }

        @Override
        public void putTo(ByteBuffer buffer, org.eclipse.jetty.http.HttpVersion version) {
            assertEquals(org.eclipse.jetty.http.HttpVersion.HTTP_2, version);
            buffer.put((byte) (this.sensitive ? 0x10 : 0)).put((byte) this.name.length).put(this.name).put((byte) this.value.length).put(this.value);
            this.writes.incrementAndGet();
        }
    }

    private static void literal(HttpFields fields, List<Literal> writes, String name, String value, boolean sensitive) {
        Literal field = new Literal(name, value, sensitive);
        writes.add(field);
        fields.add(field);
    }

    private static HttpFields fields(boolean request, boolean sensitive, boolean trailers, List<Literal> writes) {
        HttpFields fields = new HttpFields();
        if (sensitive) {
            literal(fields, writes, "x-private", "repeat-value", true);
        } else {
            fields.add("x-private", "repeat-value");
        }
        fields.add("x-repeat", "same");
        if (sensitive) {
            literal(fields, writes, "x-repeat", "same", true);
        } else {
            fields.add("x-repeat", "same");
        }
        if (!trailers) {
            if (sensitive) {
                literal(fields, writes, "content-type", "text/plain", true);
            } else {
                fields.add("content-type", "text/plain");
            }
            // Explicit ordinary literals avoid Jetty's name-based cookie sensitivity policy.
            literal(fields, writes, request ? "cookie" : "set-cookie", "public=one", false);
            literal(fields, writes, request ? "cookie" : "set-cookie", "private=two", sensitive);
            if (request) {
                literal(fields, writes, "authorization", CREDENTIALS, true);
            } else {
                literal(fields, writes, "www-authenticate", CHALLENGES.get(0), false);
                literal(fields, writes, "www-authenticate", CHALLENGES.get(1), sensitive);
            }
        }
        if (!request) {
            literal(fields, writes, "authentication-info", AUTHENTICATION_INFO.get(0), false);
            literal(fields, writes, "authentication-info", AUTHENTICATION_INFO.get(1), sensitive);
        }
        return fields;
    }

    private static void assertValues(HttpFields fields, boolean request, boolean trailers) {
        assertEquals("repeat-value", fields.get("x-private"));
        assertEquals(List.of("same", "same"), fields.getValuesList("x-repeat"));
        if (!request) {
            assertEquals(AUTHENTICATION_INFO, fields.getValuesList("authentication-info"));
        }
        if (!trailers) {
            assertEquals("text/plain", fields.get("content-type"));
            if (request) {
                assertEquals("public=one; private=two", fields.get("cookie"));
                assertEquals(List.of(CREDENTIALS), fields.getValuesList("authorization"));
            } else {
                assertEquals(List.of("public=one", "private=two"), fields.getValuesList("set-cookie"));
                assertEquals(CHALLENGES, fields.getValuesList("www-authenticate"));
            }
        }
    }

    private static final class ObservedRequest {
        final Stream                  stream;
        final MetaData.Request        initial;
        final CompletableFuture<Void> ended = new CompletableFuture<>();
        HttpFields trailers;

        private ObservedRequest(Stream stream, MetaData.Request initial) {
            this.stream = stream;
            this.initial = initial;
        }
    }

    private static final class ObservedResponse extends Stream.Listener.Adapter {
        final CompletableFuture<Void>           ended       = new CompletableFuture<>();
        final List<MetaData.Response>           information = new ArrayList<>();
        final LinkedBlockingQueue<ObservedPush> pushes      = new LinkedBlockingQueue<>();
        MetaData.Response initial;
        HttpFields        trailers;

        @Override
        public Stream.Listener onPush(Stream stream, PushPromiseFrame frame) {
            ObservedPush push = new ObservedPush(stream, frame);
            this.pushes.add(push);
            return push.response;
        }

        @Override
        public void onHeaders(Stream stream, HeadersFrame frame) {
            if (frame.getMetaData() instanceof MetaData.Response response) {
                if (response.getStatus() < 200) {
                    this.information.add(response);
                } else {
                    this.initial = response;
                }
            } else {
                this.trailers = frame.getMetaData().getFields();
            }
            if (frame.isEndStream()) {
                this.ended.complete(null);
            }
        }

        @Override
        public void onData(Stream stream, DataFrame frame, Callback callback) {
            if (frame.getData().hasRemaining()) {
                this.ended.completeExceptionally(new AssertionError("unexpected response body"));
            }
            if (frame.isEndStream()) {
                this.ended.complete(null);
            }
            callback.succeeded();
        }

        @Override
        public void onReset(Stream stream, ResetFrame frame) {
            this.ended.completeExceptionally(new AssertionError("unexpected reset: " + frame));
        }
    }

    private static final class ObservedPush {
        final Stream           stream;
        final PushPromiseFrame frame;
        final ObservedResponse response = new ObservedResponse();

        private ObservedPush(Stream stream, PushPromiseFrame frame) {
            this.stream = stream;
            this.frame = frame;
        }
    }

    private static final class CopiedPromise implements AutoCloseable {
        final long        parent;
        final long        promised;
        final HttpHeaders headers;

        private CopiedPromise(Http2PushPromiseEvent event) {
            this.parent = event.streamId();
            this.promised = event.promisedStreamId();
            this.headers = new DefaultHttpHeaders().appendHeaders(event.headers());
        }

        @Override
        public void close() {
            this.headers.release();
        }
    }

    private final class Bridge implements AutoCloseable {
        final NetManager                            manager               = new NetManager();
        final HTTP2Client                           client                = new HTTP2Client();
        final Server                                server                = new Server();
        final InteropTls                            tls;
        final Queue<Throwable>                      errors                = new ConcurrentLinkedQueue<>();
        final LinkedBlockingQueue<FullHttpRequest>  requests              = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<FullHttpResponse> responses             = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<ObservedRequest>  received              = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<CopiedPromise>    promises              = new LinkedBlockingQueue<>();
        final CompletableFuture<NetChannel>         accepted              = new CompletableFuture<>();
        final WireCapture                           requestWire           = new WireCapture();
        final WireCapture                           responseWire          = new WireCapture();
        final AtomicInteger                         incomingContinuations = new AtomicInteger();
        final int                                   frontendPort;
        NetChannel front;
        NetChannel back;
        Session    session;
        volatile boolean closing;

        private Bridge() throws Exception {
            this.tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
            try {
                RawHTTP2ServerConnectionFactory http2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), this.listener());
                if (oneSlot) {
                    http2.setMaxHeaderBlockFragment(7);
                }
                ServerConnector connector;
                if (this.tls == null) {
                    connector = new ServerConnector(this.server, http2);
                } else {
                    SslContextFactory.Server ssl = new SslContextFactory.Server();
                    ssl.setSslContext(this.tls.serverContext);
                    ssl.setIncludeProtocols(transport);
                    ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                    connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, http2);
                }
                connector.setHost("127.0.0.1");
                connector.setPort(0);
                this.server.addConnector(connector);
                this.server.start();

                this.back = this.manager.connectSync(new InetSocketAddress("localhost", connector.getLocalPort()), ctx -> this.initialize(ctx, false), SoConfig.TCP());
                this.back.flush().get(5, TimeUnit.SECONDS);
                NetListen listen = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> this.initialize(ctx, true), SoConfig.TCP());
                this.frontendPort = listen.getListenPort();
                this.client.setProtocols(List.of("h2"));
                SslContextFactory.Client ssl = null;
                if (this.tls != null) {
                    ssl = new SslContextFactory.Client();
                    ssl.setSslContext(this.tls.clientContext);
                    ssl.setIncludeProtocols(transport);
                    ssl.setEndpointIdentificationAlgorithm("HTTPS");
                    this.client.addBean(ssl);
                }
                this.client.start();
                FuturePromise<Session> connected = new FuturePromise<>();
                this.client.connect(ssl, new InetSocketAddress("localhost", this.frontendPort), new Session.Listener.Adapter() {
                    @Override
                    public void onFailure(Session session, Throwable failure) {
                        if (!closing) {
                            errors.add(failure);
                        }
                    }

                    @Override
                    public void onGoAway(Session session, GoAwayFrame frame) {
                        if (!closing) {
                            errors.add(new AssertionError(frame));
                        }
                    }
                }, connected);
                this.session = connected.get(5, TimeUnit.SECONDS);
                this.front = this.accepted.get(5, TimeUnit.SECONDS);
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void initialize(ProtoBuildContext context, boolean serverMode) {
            // Both sides of this bridge are configured for the same public frontend origin.
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            if (this.tls != null) {
                SslConfig ssl = this.tls.netaConfig(serverMode, "h2");
                ssl.setProtocols(new String[] { transport });
                if (!serverMode) {
                    ssl.setPeerHost("localhost");
                    ssl.setEndpointAlgorithm("HTTPS");
                }
                context.addLast("tls", limits, new SslDuplex(ssl));
            }

            context.addLast("frames", limits, new Http2FrameDuplex(serverMode));
            context.addLastEncoder("wire", limits, serverMode ? this.responseWire : this.requestWire);
            context.addLastDecoder("fragments", limits, (ProtoHandler<Http2Frame, Http2Frame>) (ctx, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    Http2Frame frame = src.takeMessage();
                    if (!serverMode && frame.type() == 9) {
                        this.incomingContinuations.incrementAndGet();
                    }
                    assertTrue(dst.offerMessage(frame));
                }
                return ProtoStatus.Next;
            });
            context.addLast("messages", limits, new Http2ObjectDuplex(serverMode));
            context.addLastDecoder("aggregate", limits, serverMode ? new HttpRequestAggregator() : new HttpResponseAggregator());
            context.addLastDecoder("capture", limits, new ProtoHandler<HttpObject, Object>() {
                @Override
                public void onInit(String name, int size, ProtoContext ctx) {
                    if (serverMode) {
                        accepted.complete((NetChannel) ctx.getChannel());
                    }
                }

                @Override
                public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                    while (src.hasMore()) {
                        if (tls != null) {
                            assertEquals("h2", ctx.context(SslContext.class).getApplicationProtocol());
                        }
                        HttpObject message = src.takeMessage();
                        if (serverMode) {
                            requests.add((FullHttpRequest) message);
                        } else {
                            responses.add((FullHttpResponse) message);
                        }
                    }
                    return ProtoStatus.Next;
                }

                @Override
                public ProtoStatus onError(ProtoContext ctx, Throwable failure, ProtoExceptionHolder holder) {
                    errors.add(failure);
                    return ProtoStatus.Next;
                }

                @Override
                public boolean onEvent(ProtoContext ctx, SoEvent event) {
                    if (!(event.getData() instanceof AbstractHttp2Event data)) {
                        return true;
                    }

                    CopiedPromise copy = null;

                    try {
                        if (data instanceof Http2PushPromiseEvent) {
                            assertFalse(serverMode);
                            assertTrue(data.isRemote());
                            copy = new CopiedPromise((Http2PushPromiseEvent) data);
                        } else if (!closing && (data instanceof Http2ResetEvent || data instanceof Http2GoawayEvent)) {
                            errors.add(new AssertionError("unexpected HTTP/2 event: " + data));
                        }
                    } finally {
                        data.release();
                    }
                    if (copy != null) {
                        promises.add(copy);
                    }
                    return false;
                }
            });
        }

        private String frontendAuthority() {
            return "localhost:" + this.frontendPort;
        }

        private ServerSessionListener listener() {
            return new ServerSessionListener.Adapter() {
                @Override
                public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                    ObservedRequest request = new ObservedRequest(stream, (MetaData.Request) frame.getMetaData());
                    received.add(request);
                    if (frame.isEndStream()) {
                        request.ended.complete(null);
                    }
                    return new Stream.Listener.Adapter() {
                        @Override
                        public void onHeaders(Stream current, HeadersFrame headers) {
                            request.trailers = headers.getMetaData().getFields();
                            if (headers.isEndStream()) {
                                request.ended.complete(null);
                            }
                        }

                        @Override
                        public void onData(Stream current, DataFrame data, Callback callback) {
                            if (data.getData().hasRemaining()) {
                                request.ended.completeExceptionally(new AssertionError("unexpected request body"));
                            }
                            if (data.isEndStream()) {
                                request.ended.complete(null);
                            }
                            callback.succeeded();
                        }

                        @Override
                        public void onReset(Stream current, ResetFrame reset) {
                            request.ended.completeExceptionally(new AssertionError(reset));
                        }
                    };
                }

                @Override
                public void onFailure(Session session, Throwable failure) {
                    if (!closing) {
                        errors.add(failure);
                    }
                }

                @Override
                public void onGoAway(Session session, GoAwayFrame frame) {
                    if (!closing) {
                        errors.add(new AssertionError(frame));
                    }
                }
            };
        }

        private void exchange(boolean sensitive, boolean trailers, boolean controls, boolean information) throws Exception {
            this.exchange(sensitive, trailers, controls, information, false);
        }

        private void exchange(boolean sensitive, boolean trailers, boolean controls, boolean information, boolean push) throws Exception {
            this.exchange(sensitive, trailers, controls, information, push, null, null);
        }

        private void exchange(boolean sensitive, boolean trailers, boolean controls, boolean information, boolean push, String explicitScheme, String proxy) throws Exception {
            this.exchange(sensitive, trailers, controls, information, push, explicitScheme, proxy, 200);
        }

        private void exchange(boolean sensitive, boolean trailers, boolean controls, boolean information, boolean push, String explicitScheme, String proxy, int finalStatus) throws Exception {
            List<Literal> requestLiterals = new ArrayList<>();
            HttpFields fields = fields(true, sensitive, trailers, requestLiterals);
            HttpFields initial = trailers ? new HttpFields() : fields;
            String scheme = explicitScheme != null ? explicitScheme : tls == null ? "http" : "https";
            if (proxy != null) {
                literal(initial, requestLiterals, "x-forwarded-proto", proxy, !sensitive);
            }
            MetaData metadata;
            if ((controls && sensitive) || explicitScheme != null) {
                HttpFields all = new HttpFields();
                literal(all, requestLiterals, ":method", "GET", controls && sensitive);
                literal(all, requestLiterals, ":path", "/forward", controls && sensitive);
                literal(all, requestLiterals, ":scheme", scheme, controls && sensitive);
                literal(all, requestLiterals, ":authority", this.frontendAuthority(), controls && sensitive);
                for (HttpField field : initial)
                    all.add(field);
                metadata = new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, all);
            } else {
                metadata = new MetaData.Request("GET", scheme, new HostPortHttpField(this.frontendAuthority()), "/forward", org.eclipse.jetty.http.HttpVersion.HTTP_2, initial, -1);
            }

            ObservedResponse clientResponse = new ObservedResponse();
            FuturePromise<Stream> opened = new FuturePromise<>();
            this.session.newStream(new HeadersFrame(metadata, null, !trailers), opened, clientResponse);
            Stream clientStream = opened.get(5, TimeUnit.SECONDS);
            if (trailers) {
                send(clientStream, new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields), true);
            }

            FullHttpRequest request = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(request, this.errors.toString());
            FullHttpRequest copy;
            try {
                assertFalse(request.isBad(), request.badReason());
                assertEquals(0, request.content().readableBytes());
                HttpHeaders[] blocks = request.hasTrailingHeaders() ? new HttpHeaders[] { request, request.trailingHeaders() } : new HttpHeaders[] { request };
                copy = new DefaultFullHttpRequest(new DefaultHttpRequest(request), blocks, ByteBuf.EMPTY);
                copy.streamId(clientStream.getId() + 100);
            } finally {
                request.release();
            }

            this.forward(copy, this.back);
            for (Literal literal : requestLiterals)
                assertEquals(1, literal.writes.get());

            ObservedRequest serverRequest = this.received.poll(5, TimeUnit.SECONDS);
            assertNotNull(serverRequest, "scheme=" + scheme + ", proxy=" + proxy + ", sensitive=" + sensitive + ": " + this.errors);
            serverRequest.ended.get(5, TimeUnit.SECONDS);

            assertEquals(clientStream.getId() + 100, serverRequest.stream.getId());
            assertEquals("GET", serverRequest.initial.getMethod());
            assertEquals("/forward", serverRequest.initial.getURI().getPath());
            assertEquals(scheme, serverRequest.initial.getURI().getScheme());
            assertValues(trailers ? serverRequest.trailers : serverRequest.initial.getFields(), true, trailers);

            // The decoded fields do not expose the HPACK indexing choice. Check the forwarded wire block.
            WireBlock requestBlock = this.requestWire.take(serverRequest.stream.getId());
            requestBlock.assertField(":method", "GET", controls && sensitive);
            requestBlock.assertField(":path", "/forward", controls && sensitive);
            requestBlock.assertField(":authority", this.frontendAuthority(), controls && sensitive);
            requestBlock.assertField(":scheme", scheme, controls && sensitive);
            if (explicitScheme != null) {
                assertEquals(proxy == null ? List.of() : List.of(proxy), serverRequest.initial.getFields().getValuesList("x-forwarded-proto"));
                if (proxy == null) {
                    assertTrue(requestBlock.fields.stream().noneMatch(field -> StringUtils.equals(field.name, "x-forwarded-proto")));
                } else {
                    requestBlock.assertField("x-forwarded-proto", proxy, !sensitive);
                }
            }

            (trailers ? this.requestWire.take(serverRequest.stream.getId()) : requestBlock).assertRegular(true, sensitive, trailers);
            if (push) {
                this.push(serverRequest.stream, clientStream.getId(), clientResponse, sensitive, controls);
            }
            if (information) {
                for (int status : new int[] { 100, 102, 103 }) {
                    this.respond(serverRequest.stream, clientStream.getId(), status, sensitive, false, controls);
                }
            }
            this.respond(serverRequest.stream, clientStream.getId(), finalStatus, !information && sensitive, trailers, controls);

            clientResponse.ended.get(5, TimeUnit.SECONDS);

            assertNotNull(clientResponse.initial);
            assertEquals(finalStatus, clientResponse.initial.getStatus());
            if (finalStatus == 405) {
                assertEquals(ALLOWED_METHODS, clientResponse.initial.getFields().getValuesList("allow"));
            }
            assertEquals(information ? List.of(100, 102, 103) : List.of(), clientResponse.information.stream().map(MetaData.Response::getStatus).toList());
            for (MetaData.Response interim : clientResponse.information) {
                assertValues(interim.getFields(), false, false);
            }

            assertValues(trailers ? clientResponse.trailers : clientResponse.initial.getFields(), false, trailers);
            if (trailers) {
                assertTrue(clientResponse.initial.getFields().getValuesList("authentication-info").isEmpty());
            }
            assertTrue(clientResponse.pushes.isEmpty());
        }

        private void exchangeHopBudget(String method, String initialBudget, String expectedUpstream) throws Exception {
            HttpFields initial = new HttpFields();
            if (initialBudget != null) {
                initial.add(HttpHeaderNames.MAX_FORWARDS, initialBudget);
            }
            String scheme = this.tls == null ? "http" : "https";
            MetaData.Request metadata = new MetaData.Request(method, scheme, new HostPortHttpField(this.frontendAuthority()), "/max-forwards", org.eclipse.jetty.http.HttpVersion.HTTP_2, initial, -1);
            ObservedResponse downstream = new ObservedResponse();
            FuturePromise<Stream> opened = new FuturePromise<>();
            this.session.newStream(new HeadersFrame(metadata, null, true), opened, downstream);
            int streamId = opened.get(5, TimeUnit.SECONDS).getId();

            FullHttpRequest request = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(request, this.errors.toString());
            FullHttpRequest forwarded = null;
            try {
                assertFalse(request.isBad(), request.badReason());
                assertEquals(initialBudget, request.getString(HttpHeaderNames.MAX_FORWARDS));

                // The relay application applies its own hop budget before publishing to the upstream codec.
                BigInteger remaining = initialBudget == null ? null : new BigInteger(request.getString(HttpHeaderNames.MAX_FORWARDS));
                if (remaining == null || remaining.signum() > 0) {
                    forwarded = new DefaultFullHttpRequest(new DefaultHttpRequest(request), new HttpHeaders[] { request }, ByteBuf.EMPTY);
                    forwarded.streamId(streamId + 100);
                    if (remaining != null) {
                        forwarded.setHeader(HttpHeaderNames.MAX_FORWARDS, remaining.subtract(BigInteger.ONE).min(BigInteger.valueOf(3)).toString());
                    }
                }
            } finally {
                request.release();
            }

            FullHttpResponse response;
            int expectedStatus;
            if (forwarded == null) {
                assertTrue(this.received.isEmpty());
                assertTrue(this.requestWire.blocks.isEmpty());
                expectedStatus = 204;
                response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.NO_CONTENT);
            } else {
                this.forward(forwarded, this.back);
                ObservedRequest upstream = this.received.poll(5, TimeUnit.SECONDS);
                assertNotNull(upstream, this.errors.toString());
                upstream.ended.get(5, TimeUnit.SECONDS);
                assertEquals(streamId + 100, upstream.stream.getId());
                assertEquals(method, upstream.initial.getMethod());
                assertEquals(expectedUpstream, upstream.initial.getFields().get(HttpHeaderNames.MAX_FORWARDS));
                WireBlock wire = this.requestWire.take(upstream.stream.getId());
                if (expectedUpstream == null) {
                    wire.assertFields(HttpHeaderNames.MAX_FORWARDS, List.of());
                } else {
                    wire.assertField(HttpHeaderNames.MAX_FORWARDS, expectedUpstream, false);
                }

                expectedStatus = 200;
                send(upstream.stream, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, expectedStatus, new HttpFields()), true);
                response = this.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, this.errors.toString());
            }

            response.streamId(streamId);
            this.forward(response, this.front);
            downstream.ended.get(5, TimeUnit.SECONDS);
            assertEquals(expectedStatus, downstream.initial.getStatus());
            this.responseWire.take(streamId).assertField(":status", Integer.toString(expectedStatus), false);
        }

        private void push(Stream parent, int downstreamParent, ObservedResponse clientResponse, boolean sensitive, boolean controls) throws Exception {
            List<Literal> literals = new ArrayList<>();
            HttpFields regular = fields(true, sensitive, true, literals);
            if (sensitive) {
                literal(regular, literals, "content-type", "text/plain", true);
            } else {
                regular.add("content-type", "text/plain");
            }
            String scheme = this.tls == null ? "http" : "https";
            MetaData metadata;
            if (controls && sensitive) {
                HttpFields all = new HttpFields();
                literal(all, literals, ":method", "GET", true);
                literal(all, literals, ":path", "/pushed", true);
                literal(all, literals, ":scheme", scheme, true);
                literal(all, literals, ":authority", this.frontendAuthority(), true);
                for (HttpField field : regular)
                    all.add(field);
                metadata = new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, all);
            } else {
                metadata = new MetaData.Request("GET", scheme, new HostPortHttpField(this.frontendAuthority()), "/pushed", org.eclipse.jetty.http.HttpVersion.HTTP_2, regular, -1);
            }

            FuturePromise<Stream> opened = new FuturePromise<>();
            parent.push(new PushPromiseFrame(parent.getId(), metadata), opened, new Stream.Listener.Adapter() {
                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    if (!closing) {
                        errors.add(new AssertionError(frame));
                    }
                }
            });
            Stream pushed = opened.get(5, TimeUnit.SECONDS);
            int forwardedId = pushed.getId() + 200;
            CopiedPromise copy = this.promises.poll(5, TimeUnit.SECONDS);
            assertNotNull(copy, this.errors.toString());
            try (copy) {
                assertEquals(parent.getId(), copy.parent);
                assertEquals(pushed.getId(), copy.promised);
                this.front.fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(downstreamParent, forwardedId, copy.headers));
            }
            for (Literal literal : literals)
                assertEquals(1, literal.writes.get());
            WireBlock wire = this.responseWire.take(forwardedId);
            wire.assertField(":method", "GET", controls && sensitive);
            wire.assertField(":path", "/pushed", controls && sensitive);
            wire.assertField(":scheme", scheme, controls && sensitive);
            wire.assertField(":authority", this.frontendAuthority(), controls && sensitive);
            wire.assertRegular(true, sensitive, true);
            wire.assertField("content-type", "text/plain", sensitive);
            ObservedPush receivedPush = clientResponse.pushes.poll(5, TimeUnit.SECONDS);
            assertNotNull(receivedPush, this.errors.toString());
            assertEquals(downstreamParent, receivedPush.frame.getStreamId());
            assertEquals(forwardedId, receivedPush.frame.getPromisedStreamId());
            assertEquals(forwardedId, receivedPush.stream.getId());
            MetaData.Request request = (MetaData.Request) receivedPush.frame.getMetaData();
            assertEquals("GET", request.getMethod());
            assertEquals("/pushed", request.getURI().getPath());
            assertEquals(scheme, request.getURI().getScheme());
            assertEquals(this.frontendAuthority(), request.getURI().getAuthority());
            assertValues(request.getFields(), true, true);
            assertEquals("text/plain", request.getFields().get("content-type"));
            this.respond(pushed, forwardedId, 200, sensitive, false, controls);
            receivedPush.response.ended.get(5, TimeUnit.SECONDS);

            assertNotNull(receivedPush.response.initial);
            assertEquals(200, receivedPush.response.initial.getStatus());
            assertValues(receivedPush.response.initial.getFields(), false, false);
            assertTrue(receivedPush.response.pushes.isEmpty());
        }

        private void respond(Stream stream, int downstreamId, int status, boolean sensitive, boolean trailers, boolean controls) throws Exception {
            List<Literal> literals = new ArrayList<>();
            HttpFields fields = fields(false, sensitive, trailers, literals);
            HttpFields initial = trailers ? new HttpFields() : fields;
            if (status == 405) {
                for (String methods : ALLOWED_METHODS) {
                    initial.add("allow", methods);
                }
            }
            MetaData metadata;
            if (controls && sensitive) {
                HttpFields all = new HttpFields();
                literal(all, literals, ":status", Integer.toString(status), true);
                for (HttpField field : initial)
                    all.add(field);
                metadata = new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, all);
            } else {
                metadata = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, status, initial);
            }
            send(stream, metadata, status >= 200 && !trailers);
            if (trailers) {
                send(stream, new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields), true);
            }
            FullHttpResponse response = this.responses.poll(5, TimeUnit.SECONDS);
            assertNotNull(response, this.errors.toString());
            FullHttpResponse copy;
            try {
                assertFalse(response.isBad(), response.badReason());
                assertEquals(status, response.status().code());
                assertEquals(0, response.content().readableBytes());
                copy = new DefaultFullHttpResponse(new DefaultHttpResponse(response), ByteBuf.EMPTY, response.hasTrailingHeaders() ? new HttpHeaders[] { response, response.trailingHeaders() } : new HttpHeaders[] { response });
                copy.streamId(downstreamId);
            } finally {
                response.release();
            }
            this.forward(copy, this.front);
            for (Literal literal : literals)
                assertEquals(1, literal.writes.get());
            WireBlock block = this.responseWire.take(downstreamId);
            block.assertField(":status", Integer.toString(status), controls && sensitive);
            if (status == 405) {
                block.assertFields("allow", ALLOWED_METHODS, false, false);
            }
            (trailers ? this.responseWire.take(downstreamId) : block).assertRegular(false, sensitive, trailers);
        }

        private void forward(HttpObject object, NetChannel destination) throws Exception {
            if (!staged) {
                destination.sendData(object).get(5, TimeUnit.SECONDS);
                return;
            }
            try {
                long id = object.streamId();
                HttpObject line = object instanceof FullHttpRequest ? new DefaultHttpRequest((HttpRequest) object) : new DefaultHttpResponse((HttpResponse) object);
                destination.sendData(line).get(5, TimeUnit.SECONDS);
                destination.sendData(new DefaultLastHttpHeaders().appendHeaders((HttpHeaders) object).streamId(id)).get(5, TimeUnit.SECONDS);
                TrailerHttpHeaders tail = object instanceof FullHttpRequest ? (((FullHttpRequest) object).hasTrailingHeaders() ? ((FullHttpRequest) object).trailingHeaders() : null) : (((FullHttpResponse) object).hasTrailingHeaders() ? ((FullHttpResponse) object).trailingHeaders() : null);
                if (tail != null) {
                    destination.sendData(new DefaultTrailerHttpHeaders().appendHeaders(tail).streamId(id)).get(5, TimeUnit.SECONDS);
                }
                destination.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id)).get(5, TimeUnit.SECONDS);
            } finally {
                object.release();
            }
        }

        private void healthy() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertTrue(this.requests.isEmpty());
            assertTrue(this.responses.isEmpty());
            assertTrue(this.received.isEmpty());
            assertTrue(this.promises.isEmpty());
            assertTrue(this.requestWire.blocks.isEmpty());
            assertTrue(this.responseWire.blocks.isEmpty());
            assertFalse(this.front.isClose());
            assertFalse(this.back.isClose());
            assertFalse(this.session.isClosed());
            if (oneSlot) {
                assertTrue(this.incomingContinuations.get() > 0, "independent response fragmentation exercised");
            }
        }

        @Override
        public void close() throws Exception {
            this.closing = true;
            try {
                this.client.stop();
            } finally {
                try {
                    this.manager.shutdown();
                } finally {
                    try {
                        this.server.stop();
                    } finally {
                        free(this.requests);
                        free(this.responses);
                        CopiedPromise promise;
                        while ((promise = this.promises.poll()) != null)
                            promise.close();
                    }
                }
            }
        }
    }

    private static void send(Stream stream, MetaData metadata, boolean end) throws Exception {
        CompletableFuture<Void> sent = new CompletableFuture<>();
        stream.headers(new HeadersFrame(stream.getId(), metadata, null, end), Callback.from(() -> sent.complete(null), sent::completeExceptionally));
        sent.get(5, TimeUnit.SECONDS);
    }

    private static final class WireField {
        private final String name;
        private final String value;
        private final boolean sensitive;

        private WireField(String name, String value, boolean sensitive) {
            this.name = name;
            this.value = value;
            this.sensitive = sensitive;
        }

        public String getName() {
            return this.name;
        }

        public String getValue() {
            return this.value;
        }

        public boolean isSensitive() {
            return this.sensitive;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof WireField other
                && java.util.Objects.equals(this.name, other.name)
                && java.util.Objects.equals(this.value, other.value)
                && this.sensitive == other.sensitive;
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.name);
            hash = 31 * hash + java.util.Objects.hashCode(this.value);
            hash = 31 * hash + Boolean.hashCode(this.sensitive);
            return hash;
        }

        @Override
        public String toString() {
            return "WireField[name=" + this.name + ", value=" + this.value + ", sensitive=" + this.sensitive + "]";
        }
    }

    private static final class WireBlock {
        private final long stream;
        private final List<WireField> fields;

        private WireBlock(long stream, List<WireField> fields) {
            this.stream = stream;
            this.fields = fields;
        }

        private void assertField(String name, String value, boolean... sensitivity) {
            assertFields(name, java.util.Collections.nCopies(sensitivity.length, value), sensitivity);
        }

        private void assertFields(String name, List<String> values, boolean... sensitivity) {
            List<WireField> matching = this.fields.stream().filter(field -> StringUtils.equals(field.name, name)).toList();
            assertEquals(values, matching.stream().map(WireField::getValue).toList(), name);
            assertEquals(sensitivity.length, matching.size(), name);
            for (int i = 0; i < sensitivity.length; i++) {
                assertEquals(sensitivity[i], matching.get(i).sensitive, name + "[" + i + "]");
            }
        }

        private void assertRegular(boolean request, boolean sensitive, boolean trailers) {
            assertField("x-private", "repeat-value", sensitive);
            assertField("x-repeat", "same", false, sensitive);
            if (!request) {
                assertFields("authentication-info", AUTHENTICATION_INFO, false, sensitive);
            }
            if (!trailers) {
                assertField("content-type", "text/plain", sensitive);
                if (request) {
                    assertField("cookie", "public=one; private=two", sensitive);
                    assertField("authorization", CREDENTIALS, true);
                } else {
                    assertFields("set-cookie", List.of("public=one", "private=two"), false, sensitive);
                    assertFields("www-authenticate", CHALLENGES, false, sensitive);
                }
            }
        }

        public long getStream() {
            return this.stream;
        }

        public List<WireField> getFields() {
            return this.fields;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof WireBlock other
                && this.stream == other.stream
                && java.util.Objects.equals(this.fields, other.fields);
        }

        @Override
        public int hashCode() {
            int hash = Long.hashCode(this.stream);
            hash = 31 * hash + java.util.Objects.hashCode(this.fields);
            return hash;
        }

        @Override
        public String toString() {
            return "WireBlock[stream=" + this.stream + ", fields=" + this.fields + "]";
        }
    }

    /** Inspect representation bits using Jetty's integer/string decoders and table implementation. */
    private static final class WireCapture implements ProtoHandler<Http2Frame, Http2Frame> {
        final LinkedBlockingQueue<WireBlock> blocks  = new LinkedBlockingQueue<>();
        final HpackContext                   table   = new HpackDecoder(65536).getHpackContext();
        final ByteArrayOutputStream          pending = new ByteArrayOutputStream();
        long stream;
        long promised;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Http2Frame> src, ProtoSndQueue<Http2Frame> dst) throws Throwable {
            while (src.hasMore() && dst.hasSlot()) {
                Http2Frame frame = src.takeMessage();
                if (frame.type() == 1 || frame.type() == 5 || frame.type() == 9) {
                    int offset = frame.payloadOffset();
                    int length = frame.payloadLength();
                    if (frame.type() != 9) {
                        assertEquals(0, this.pending.size());
                        assertEquals(0, frame.flags() & (8 | 32));
                        this.stream = frame.streamId();
                        this.promised = 0;
                        if (frame.type() == 5) {
                            this.promised = ByteBuffer.wrap(frame.payload()).getInt(offset) & 0x7fffffff;
                            offset += 4;
                            length -= 4;
                        }
                    } else {
                        assertEquals(this.stream, frame.streamId());
                    }
                    this.pending.write(frame.payload(), offset, length);
                    if ((frame.flags() & 4) != 0) {
                        this.blocks.add(new WireBlock(this.promised == 0 ? this.stream : this.promised, this.read(this.pending.toByteArray())));
                        this.pending.reset();
                    }
                }
                assertTrue(dst.offerMessage(frame));
            }
            return ProtoStatus.Next;
        }

        private WireBlock take(long stream) throws InterruptedException {
            WireBlock block = this.blocks.poll(5, TimeUnit.SECONDS);
            assertNotNull(block, "expected outgoing field block for " + stream);
            assertEquals(stream, block.stream);
            return block;
        }

        private List<WireField> read(byte[] bytes) throws Exception {
            List<WireField> fields = new ArrayList<>();
            ByteBuffer buffer = ByteBuffer.wrap(bytes);

            while (buffer.hasRemaining()) {
                int first = buffer.get(buffer.position()) & 255;
                if ((first & 0xe0) == 0x20) {
                    this.table.resize(integer(buffer, 5));
                    continue;
                }

                HttpField field;
                if ((first & 0x80) != 0) {
                    field = this.table.get(integer(buffer, 7)).getHttpField();
                } else {
                    int index = integer(buffer, (first & 0x40) != 0 ? 6 : 4);
                    String name = index == 0 ? string(buffer) : this.table.get(index).getHttpField().getName();
                    field = new HttpField(name, string(buffer));
                    if ((first & 0x40) != 0) {
                        this.table.add(field);
                    }
                }
                fields.add(new WireField(field.getName(), field.getValue(), (first & 0xf0) == 0x10));
            }

            return fields;
        }

        private static int integer(ByteBuffer buffer, int prefix) {
            NBitIntegerDecoder decoder = new NBitIntegerDecoder();
            decoder.setPrefix(prefix);
            int value = decoder.decodeInt(buffer);
            assertTrue(value >= 0);
            return value;
        }

        private static String string(ByteBuffer buffer) throws Exception {
            NBitStringDecoder decoder = new NBitStringDecoder();
            decoder.setPrefix(8);
            String value = decoder.decode(buffer);
            assertNotNull(value);
            return value;
        }
    }
}
