/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.encoder;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPOutputStream;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.function.Release;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import static org.junit.jupiter.api.Assertions.*;

abstract class Http1EncoderInteropTestSupport extends AbstractHttpTest {
    static final String PARTIAL_MULTIPART_TYPE = "multipart/byteranges; boundary=sample";

    static final String PARTIAL_MULTIPART_BODY = "--sample\r\nContent-Type: text/plain\r\nContent-Range: bytes 2-4/10\r\n\r\n234\r\n" + "--sample\r\nContent-Type: text/plain\r\nContent-Range: bytes 7-8/10\r\n\r\n78\r\n--sample--\r\n";

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { true, false }, new Object[] { false, true }, new Object[] { true, true });
    }

    final InteropTls tls;

    private final boolean oneSlot;

    Http1EncoderInteropTestSupport(boolean secure, boolean oneSlot) throws Exception {
        this.tls = secure ? new InteropTls() : null;
        this.oneSlot = oneSlot;
    }

    static byte[] gzip(String body) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(bytes)) {
            gzip.write(body.getBytes(StandardCharsets.US_ASCII));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    static final class HeaderReleaseProbe implements AutoCloseable {
        private final ByteBuf       first          = ascii("first");
        private final ByteBuf       second         = ascii("second");
        final         ByteBuf       body           = ascii("release-body");
        private final AtomicInteger firstReleases  = new AtomicInteger();
        private final AtomicInteger secondReleases = new AtomicInteger();
        private final boolean       error;

        HeaderReleaseProbe(boolean error) {
            this.error = error;
        }

        DefaultLastHttpHeaders headers() {
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(this.body.readableBytes()));
            headers.addHeaderEntry(this.entry("X-First", this.first, this.firstReleases, true));
            headers.addHeaderEntry(this.entry("X-Second", this.second, this.secondReleases, false));
            return headers;
        }

        DefaultLastHttpHeaders mutatedHeaders(boolean replace) {
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(this.body.readableBytes()));
            headers.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
            headers.addHeader("X-Keep", "stable");
            headers.addHeaderEntry(this.entry("X-Mutate", this.second, this.secondReleases, false));
            headers.addHeaderEntry(this.entry("x-mutate", this.first, this.firstReleases, true));
            try {
                if (replace) {
                    headers.setHeader("X-Mutate", "changed");
                } else {
                    headers.removeHeader("X-Mutate");
                }
                fail("missing injected release failure");
            } catch (RuntimeException | Error failure) {
                assertEquals("injected terminal header release", failure.getMessage());
            }
            return headers;
        }

        private DefaultHttpHeaderEntry entry(String name, ByteBuf pin, AtomicInteger calls, boolean fail) {
            class OwnedValue implements CharSequence, Release {
                private final ByteBuf owned = pin.retain();

                @Override
                public int length() {
                    return 5;
                }

                @Override
                public char charAt(int index) {
                    return "value".charAt(index);
                }

                @Override
                public CharSequence subSequence(int start, int end) {
                    return "value".subSequence(start, end);
                }

                @Override
                public String toString() {
                    return "value";
                }

                @Override
                public void release() {
                    calls.incrementAndGet();
                    this.owned.release();
                    if (fail) {
                        if (error) {
                            throw new AssertionError("injected terminal header release");
                        }
                        throw new IllegalStateException("injected terminal header release");
                    }
                }
            }
            // Keep the release injection at terminal cleanup, not eager field materialization.
            return new DefaultHttpHeaderEntry(name, new OwnedValue()) {
                @Override
                public String getValue() {
                    return "value";
                }
            };
        }

        void assertReleased() {
            assertEquals(1, this.firstReleases.get());
            assertEquals(1, this.secondReleases.get());
            assertEquals(1, this.first.refCnt());
            assertEquals(1, this.second.refCnt());
            assertEquals(1, this.body.refCnt());
        }

        @Override
        public void close() {
            this.first.release(this.first.refCnt());
            this.second.release(this.second.refCnt());
            this.body.release(this.body.refCnt());
        }
    }

    HttpClient jettyClient() {
        SslContextFactory.Client ssl = new SslContextFactory.Client();
        if (this.tls != null) {
            ssl.setSslContext(this.tls.clientContext);
        }
        HttpClient client = new HttpClient(ssl);
        client.setConnectTimeout(5000);
        return client;
    }

    static boolean isProtocolError(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof HttpProtocolException) {
                return true;
            }
        }
        return false;
    }

    static boolean hasTimeout(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof java.util.concurrent.TimeoutException || cause instanceof java.net.SocketTimeoutException) {
                return true;
            }
        }
        return false;
    }

    static String fieldValue(boolean ascii) {
        return "v".repeat(2600) + (ascii ? "end" : "\u0080\u00ff");
    }

    static String trailerValue(boolean ascii) {
        return "t".repeat(2100) + (ascii ? "end" : "\u0080\u00ff");
    }

    static String reason(boolean ascii) {
        return "r".repeat(2200) + (ascii ? "end" : "\u0080\u00ff");
    }

    String payload() {
        return oneSlot ? "payload".repeat(6000) : "payload";
    }

    private void boundOutput(ProtoBuildContext context) {
        if (oneSlot) {
            ProtoConfig config = new ProtoConfig();
            config.setSndSlotSize(1);
            context.addLastEncoder("bounded-output", config, (ctx, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    dst.offerMessage(src.takeMessage());
                }
                return ProtoStatus.Next;
            });
        }
    }

    final class NetaClient implements AutoCloseable {
        private final NetManager                      neta      = new NetManager();
        final         NetChannel                      channel;
        final         Queue<Throwable>                errors    = new ConcurrentLinkedQueue<>();
        final         BlockingQueue<FullHttpResponse> responses = new LinkedBlockingQueue<>();
        final         CompletableFuture<Void>         closed    = new CompletableFuture<>();

        NetaClient(int port) throws Exception {
            try {
                this.channel = this.neta.connectSync(new InetSocketAddress("127.0.0.1", port), ctx -> {
                    if (tls != null) {
                        ctx.addLast("ssl", new SslDuplex(tls.netaConfig(false, "http/1.1")));
                    }
                    boundOutput(ctx);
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
                this.channel.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> this.errors.add(p.getError()));
                this.channel.onClose(c -> this.closed.complete(null));
                if (tls != null) {
                    assertTrue(waitUntil(() -> this.channel.findProtoContext(SslContext.class).isReady(), 5000), this.errors.toString());
                }
            } catch (Exception | Error e) {
                close();
                throw e;
            }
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

    final class NetaServer implements AutoCloseable {
        private final NetManager              neta            = new NetManager();
        private final NetListen               listener;
        final         Queue<Throwable>        errors          = new ConcurrentLinkedQueue<>();
        final         AtomicInteger           requests        = new AtomicInteger();
        final         AtomicInteger           connections     = new AtomicInteger();
        final         AtomicInteger           releasedOutputs = new AtomicInteger();
        final         CompletableFuture<Void> releaseClosed   = new CompletableFuture<>();

        NetaServer() throws Exception {
            this(null, false, null, null);
        }

        NetaServer(ByteBuf releaseBody, boolean closeFromRelease) throws Exception {
            this(releaseBody, closeFromRelease, null);
        }

        NetaServer(HeaderReleaseProbe probe) throws Exception {
            this(null, false, probe);
        }

        NetaServer(ByteBuf releaseBody, boolean closeFromRelease, HeaderReleaseProbe probe) throws Exception {
            this(releaseBody, closeFromRelease, probe, null);
        }

        NetaServer(HeaderReleaseProbe probe, boolean replace) throws Exception {
            this(null, false, probe, replace);
        }

        NetaServer(ByteBuf releaseBody, boolean closeFromRelease, HeaderReleaseProbe probe, Boolean replace) throws Exception {
            try {
                this.listener = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    connections.incrementAndGet();
                    if (tls != null) {
                        ctx.addLast("ssl", new SslDuplex(tls.netaConfig(true, "http/1.1")));
                    }
                    boundOutput(ctx);
                    ctx.getChannel().subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> errors.add(p.getError()));
                    ctx.addLast("http", new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                    ctx.addLastDecoder("reply", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    requests.incrementAndGet();
                                    if (replace != null && StringUtils.equals(request.uri(), "/header-mutation")) {
                                        context.sendEncoded(new Object[] { new DefaultHttpResponse(request.protocolVersion(), HttpStatus.OK), probe.mutatedHeaders(replace), new DefaultLastHttpContent(probe.body.retain()) }).onFailed(f -> errors.add(f.getCause()));
                                        continue;
                                    }
                                    if (probe != null && StringUtils.equals(request.uri(), "/header-release-failure")) {
                                        context.getChannel().onClose(c -> releaseClosed.complete(null));
                                        context.sendEncoded(new Object[] { new DefaultHttpResponse(request.protocolVersion(), HttpStatus.OK), probe.headers(), new DefaultLastHttpContent(probe.body.retain()) }).onFailed(f -> errors.add(f.getCause()));
                                        continue;
                                    }
                                    if (releaseBody != null && StringUtils.equals(request.uri(), "/release-callback")) {
                                        context.getChannel().onClose(c -> releaseClosed.complete(null));
                                        FullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, releaseBody.retain()) {
                                            @Override
                                            public void release() {
                                                if (releasedOutputs.incrementAndGet() == 1) {
                                                    super.release();
                                                    if (closeFromRelease) {
                                                        context.getChannel().closeNow();
                                                    }
                                                }
                                            }
                                        };
                                        response.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                                        response.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(releaseBody.readableBytes()));
                                        context.sendData(response).onFailed(f -> errors.add(f.getCause()));
                                        continue;
                                    }
                                    if (StringUtils.startsWith(request.uri(), "/partial-content/")) {
                                        sendPartialContent(context, request);
                                        continue;
                                    }
                                    if (request.uri().startsWith("/reset-content/")) {
                                        sendResetContent(context, request);
                                        continue;
                                    }
                                    if (request.uri().startsWith("/staged/")) {
                                        sendStaged(context, request.uri());
                                        continue;
                                    }
                                    if (request.uri().startsWith("/model/")) {
                                        sendModel(context, request);
                                        continue;
                                    }

                                    boolean ascii = request.uri().startsWith("/ascii/");
                                    FullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.valueOf(200, reason(ascii)), ascii(payload()));
                                    if (releaseBody != null || replace != null) {
                                        response.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                                    }
                                    response.addHeader("X-Probe", StringUtils.equals(request.uri(), "/invalid") ? "safe\r\nX-Injected: yes" : fieldValue(ascii));
                                    if (request.uri().endsWith("/trailers")) {
                                        response.trailingHeaders().addHeader("X-End", trailerValue(ascii));
                                    } else {
                                        response.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(payload().length()));
                                    }
                                    context.sendData(response).onFailed(f -> errors.add(f.getCause()));
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }, TcpProvider.newConfig());
            } catch (Exception | Error e) {
                close();
                throw e;
            }
        }

        String url(String path) {
            return (tls == null ? "http" : "https") + "://127.0.0.1:" + this.listener.getListenPort() + path;
        }

        private void sendPartialContent(ProtoContext context, FullHttpRequest request) {
            String[] path = request.uri().split("/");
            boolean staged = StringUtils.equals(path[2], "staged");
            String kind = path[3];
            boolean multipart = kind.startsWith("multipart") || StringUtils.equals(kind, "conflict");
            boolean coded = kind.endsWith("-gzip");
            String body = multipart ? PARTIAL_MULTIPART_BODY : "234";
            byte[] bodyBytes = coded ? gzip(body) : body.getBytes(StandardCharsets.US_ASCII);

            HttpHeaders rangeHeaders = new DefaultHttpHeaders();
            if (StringUtils.equals(kind, "single") || StringUtils.equals(kind, "conflict")) {
                rangeHeaders.addHeader(HttpHeaderNames.CONTENT_RANGE, "bytes 2-4/10");
            }

            HttpHeaders last = new DefaultLastHttpHeaders();
            last.addHeader(HttpHeaderNames.CONTENT_TYPE, multipart ? PARTIAL_MULTIPART_TYPE : "text/plain");
            if (coded) {
                last.addHeader(HttpHeaderNames.CONTENT_ENCODING, "gzip");
            }
            last.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(bodyBytes.length));
            last.addHeader(HttpHeaderNames.ETAG, "\"range-v1\"");

            if (staged) {
                HttpObject[] parts;
                if (coded) {
                    parts = new HttpObject[] { new DefaultHttpResponse(request.protocolVersion(), HttpStatus.PARTIAL_CONTENT), rangeHeaders, last, new DefaultHttpContent(ByteBuf.wrap(Arrays.copyOf(bodyBytes, 2))), new DefaultHttpContent(ByteBuf.wrap(Arrays.copyOfRange(bodyBytes, 2, bodyBytes.length))), new DefaultLastHttpContent(ByteBuf.EMPTY) };
                } else {
                    parts = new HttpObject[] { new DefaultHttpResponse(request.protocolVersion(), HttpStatus.PARTIAL_CONTENT), rangeHeaders, last, new DefaultLastHttpContent(ByteBuf.wrap(bodyBytes)) };
                }
                for (HttpObject part : parts) {
                    if (context.getChannel().isClose() || context.getChannel().isOutputClosed()) {
                        // A rejected header can close the channel before the staged body is handed off.
                        part.release();
                    } else {
                        context.sendData(part).onFailed(f -> errors.add(f.getCause()));
                    }
                }
            } else {
                FullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.PARTIAL_CONTENT, ByteBuf.wrap(bodyBytes));
                response.appendHeaders(rangeHeaders);
                response.appendHeaders(last);
                rangeHeaders.release();
                last.release();
                context.sendData(response).onFailed(f -> errors.add(f.getCause()));
            }
        }

        private void sendResetContent(ProtoContext context, FullHttpRequest request) {
            String[] path = request.uri().split("/");
            boolean staged = StringUtils.equals(path[2], "staged");
            boolean bad = path[3].startsWith("bad-");
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.addHeader(HttpHeaderNames.CONNECTION, path[3].endsWith("close") ? "close" : "keep-alive");
            if (path[3].endsWith("length")) {
                headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, bad ? "1" : "0");
            }
            if (path[3].endsWith("chunked")) {
                headers.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
            }
            ByteBuf content = bad ? ascii("x") : ByteBuf.EMPTY;
            if (staged) {
                context.sendEncoded(new Object[] { new DefaultHttpResponse(request.protocolVersion(), HttpStatus.RESET_CONTENT), headers, new DefaultLastHttpContent(content) }).onFailed(f -> errors.add(f.getCause()));
            } else {
                FullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.RESET_CONTENT, content);
                response.appendHeaders(headers);
                headers.release();
                context.sendData(response).onFailed(f -> errors.add(f.getCause()));
            }
        }

        private void sendStaged(ProtoContext context, String path) {
            boolean chunked = path.endsWith("/chunked");
            int length = payload().length() + (path.endsWith("/short") ? 1 : path.endsWith("/long") ? -1 : 0);
            HttpHeaders headers = new DefaultLastHttpHeaders().addHeader(chunked ? HttpHeaderNames.TRANSFER_ENCODING : HttpHeaderNames.CONTENT_LENGTH, chunked ? "chunked" : Integer.toString(length));

            for (HttpObject part : new HttpObject[] { new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK), headers, new DefaultHttpContent(ascii(payload().substring(0, 3))), new DefaultLastHttpContent(ascii(payload().substring(3))) }) {
                context.sendData(part).onFailed(f -> errors.add(f.getCause()));
            }
        }

        private void sendModel(ProtoContext context, FullHttpRequest request) {
            String[] parts = request.uri().split("/");
            boolean staged = StringUtils.equals(parts[2], "staged");
            String kind = parts[3];
            DefaultHttpResponse line;
            if (StringUtils.equals(kind, "bytes")) {
                ByteBuf source = ByteBuf.wrap(("skip" + request.protocolVersion().text() + " 471 Borrowed \u0080\u00ff").getBytes(StandardCharsets.ISO_8859_1));
                try {
                    source.skipReadableBytes(4);
                    line = new DefaultHttpResponse(source);
                } finally {
                    source.release();
                }
            } else {
                line = StringUtils.equals(kind, "raw") ? new DefaultHttpResponse(request.protocolVersion().text(), "471", "Original") : new DefaultHttpResponse(request.protocolVersion(), HttpStatus.valueOf(471, "Original"));
                line.status();
            }
            HttpHeaders headers = new DefaultLastHttpHeaders().addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(payload().length()));
            HttpResponse response = staged ? line : new DefaultFullHttpResponse(line, ascii(payload()), headers);
            if (!StringUtils.equals(kind, "bytes")) {
                response.reasonText(StringUtils.equals(kind, "empty") ? null : StringUtils.equals(kind, "invalid") ? "bad\r\nX-Injected: yes" : "Changed \u0080\u00ff");
            }
            if (staged) {
                context.sendEncoded(new Object[] { response, headers, new DefaultLastHttpContent(ascii(payload())) }).onFailed(f -> errors.add(f.getCause()));
            } else {
                headers.release();
                context.sendData(response).onFailed(f -> errors.add(f.getCause()));
            }
        }

        @Override
        public void close() throws IOException {
            this.neta.shutdown();
        }
    }

    final class JettyServer implements AutoCloseable {
        private final Server                  server   = new Server();
        final         ServerConnector         connector;
        final         Queue<Throwable>        errors   = new ConcurrentLinkedQueue<>();
        final         AtomicInteger           requests = new AtomicInteger();
        final         CompletableFuture<Void> closed   = new CompletableFuture<>();

        JettyServer() throws Exception {
            HttpConnectionFactory http = new HttpConnectionFactory();
            http.addBean(new org.eclipse.jetty.io.Connection.Listener.Adapter() {
                @Override
                public void onClosed(org.eclipse.jetty.io.Connection connection) {
                    closed.complete(null);
                }
            });
            if (tls == null) {
                this.connector = new ServerConnector(this.server, http);
            } else {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls.serverContext);
                this.connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, "http/1.1"), http);
            }
            this.connector.setHost("127.0.0.1");
            this.connector.setPort(0);
            this.server.addConnector(this.connector);
            this.server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    requests.incrementAndGet();
                    try {
                        if (StringUtils.equals(target, "/header-mutation")) {
                            java.util.List<String> fields = java.util.Collections.list(request.getHeaders("X-Mutate"));
                            response.setHeader("X-Observed-Mutation", fields.isEmpty() ? "absent" : String.join(",", fields));
                            response.setHeader("X-Observed-Keep", request.getHeader("X-Keep"));
                            byte[] content = request.getInputStream().readAllBytes();
                            response.setContentLength(content.length);
                            response.getOutputStream().write(content);
                            return;
                        }
                        if (StringUtils.equals(target, "/semantics")) {
                            byte[] content = request.getInputStream().readAllBytes();
                            response.setHeader("X-Method", request.getMethod());
                            response.setHeader("X-Host", request.getHeader("Host"));
                            response.setHeader("X-Request-Target", base.getHttpURI().toString());
                            response.setHeader("X-Request-Version", request.getProtocol());
                            response.setContentLength(content.length);
                            response.getOutputStream().write(content);
                            return;
                        }

                        int index = Integer.parseInt(request.getHeader("X-Case"));
                        assertEquals(index == 1 ? "X".repeat(2300) : "POST", request.getMethod());
                        String expectedTarget = index == 1 ? "/" + "p".repeat(2000) + "?escaped=%2F" : index == 2 ? "/trailers" : "/plain";
                        assertEquals(expectedTarget, base.getHttpURI().getPathQuery());
                        assertEquals(fieldValue(false), request.getHeader("X-Probe"));
                        byte[] content = request.getInputStream().readAllBytes();
                        assertEquals(payload(), new String(content, StandardCharsets.US_ASCII));
                        if (StringUtils.equals(target, "/trailers")) {
                            assertNotNull(base.getTrailers());
                            assertEquals(trailerValue(false), base.getTrailers().get("X-End"));
                        }
                        response.setContentLength(content.length);
                        response.getOutputStream().write(content);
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
            } catch (Exception | Error e) {
                close();
                throw e;
            }
        }

        @Override
        public void close() throws Exception {
            this.server.stop();
            this.server.join();
        }
    }
}
