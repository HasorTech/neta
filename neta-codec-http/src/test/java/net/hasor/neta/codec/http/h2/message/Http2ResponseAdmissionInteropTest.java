/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.zip.GZIPOutputStream;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.http.HostPortHttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.frames.*;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},staged={2},status={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ResponseAdmissionInteropTest extends AbstractHttpTest {
    private static final String MULTIPART_TYPE  = "multipart/byteranges; boundary=segments";
    private static final String MULTIPART_RANGE = "bytes=0-2,6-8";

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean staged : new boolean[] { false, true }) {
                    for (int status : new int[] { 103, 200 }) {
                        result.add(new Object[] { transport, oneSlot, staged, status });
                    }
                }
            }
        }

        return result;
    }

    private final String  transport;
    private final boolean oneSlot;
    private final boolean staged;
    private final int     status;

    public Http2ResponseAdmissionInteropTest(String transport, boolean oneSlot, boolean staged, int status) {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.staged = staged;
        this.status = status;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedRequestsAndPushesRetireTheirConnectionRecords() throws Exception {
        try (Peer peer = new Peer()) {
            peer.pushExchange();
            peer.assertRetired();
            for (int id = 3; id < 67; id += 2) {
                peer.exchange(id);
                peer.assertRetired();
            }
            peer.barrier();

            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertTrue(peer.resets.isEmpty());
            assertTrue(peer.requests.isEmpty());
            assertFalse(peer.channel.isClose());
            assertFalse(peer.session.isClosed());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void extensionFramesPreserveNativeConnectionAndFollowingExchanges() throws Exception {
        try (Peer peer = new Peer()) {
            for (int type : new int[] { 254, 255 }) {
                byte[] payload = new byte[] { 99, 0, 0, 0, 0, 0, 0, 0, 0, 0, 88 };
                peer.sendFrame(new Http2Frame(type, 0, 0, payload, 1, 9));
                peer.barrier();
                peer.sendFrame(new Http2Frame(type, 0, 0, payload, payload.length, 0));
                peer.barrier();
            }
            peer.exchange(1);
            peer.exchange(3);
            peer.barrier();

            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertTrue(peer.resets.isEmpty());
            assertTrue(peer.requests.isEmpty());
            assertFalse(peer.channel.isClose());
            assertFalse(peer.session.isClosed());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyReceivesCancelInsteadOfRefusalAfterApplicationReceivesPost() throws Exception {
        try (Peer peer = new Peer(Http2ErrorCode.CANCEL)) {
            int id = 1;
            for (long refusal : new long[] { Http2ErrorCode.REFUSED_STREAM, Http2ResetEvent.REFUSED }) {
                CompletableFuture<ResetFrame> result = new CompletableFuture<>();
                peer.openRequest(id, HttpMethod.POST, null, new Stream.Listener.Adapter() {
                    @Override
                    public void onHeaders(Stream stream, HeadersFrame frame) {
                        result.completeExceptionally(new AssertionError("POST unexpectedly received response HEADERS"));
                    }

                    @Override
                    public void onReset(Stream stream, ResetFrame frame) {
                        result.complete(frame);
                    }
                });

                peer.channel.fireEvent(Http2ResetEvent.class, new Http2ResetEvent(id, refusal));
                ResetFrame reset = result.get(5, TimeUnit.SECONDS);
                assertEquals(id, reset.getStreamId());
                assertEquals(Http2ErrorCode.CANCEL, reset.getError());
                id += 2;
            }

            peer.exchange(id);
            peer.barrier();
            assertEquals(List.of(1L, 3L), List.copyOf(peer.resets));
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertFalse(peer.channel.isClose());
            assertFalse(peer.session.isClosed());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedEvenResponsesDoNotPreventLaterNativePushes() throws Exception {
        try (Peer peer = new Peer()) {
            for (int id : new int[] { 2, 100 }) {
                peer.respond(id, this.status);
                peer.barrier();

                assertTrue(peer.sentStreams.isEmpty(), "unsolicited stream frames: " + peer.sentStreams);
                assertTrue(peer.resets.contains((long) id));
                peer.resets.clear();
            }
            peer.pushExchange();
            peer.exchange(3);
            peer.barrier();

            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertTrue(peer.resets.isEmpty());
            assertTrue(peer.requests.isEmpty());
            assertFalse(peer.channel.isClose());
            assertFalse(peer.session.isClosed());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedResponsesLeavePeerIdsAndCompressionStateUsable() throws Exception {
        try (Peer peer = new Peer()) {
            for (int id : new int[] { 1, 101 }) {
                peer.respond(id, this.status);
                assertTrue(peer.sentStreams.isEmpty(), "unsolicited stream frames: " + peer.sentStreams);
                assertTrue(waitUntil(() -> peer.resets.contains((long) id), 5000), peer.errors.toString());
                peer.resets.clear();
                peer.barrier();
                assertTrue(peer.sentStreams.isEmpty());
            }
            for (int id : new int[] { 1, 3, 101, 103 }) {
                peer.exchange(id);
            }
            peer.barrier();

            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertTrue(peer.resets.isEmpty());
            assertTrue(peer.requests.isEmpty());
            assertFalse(peer.channel.isClose());
            assertFalse(peer.session.isClosed());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void upgradeRequiredResetsNativeStreamButForwardsHttp1Status() throws Exception {
        try (Peer peer = new Peer()) {
            CompletableFuture<Integer> reset = new CompletableFuture<>();
            peer.openRequest(1, new Stream.Listener.Adapter() {
                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    reset.completeExceptionally(new AssertionError("native HTTP/2 sent 426 response headers"));
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    reset.complete(frame.getError());
                }
            });
            peer.sendUpgradeRequired(1, HttpVersion.HTTP_2_0);
            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.get(5, TimeUnit.SECONDS).longValue());

            int id = 3;
            for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
                CompletableFuture<MetaData.Response> response = new CompletableFuture<>();
                CompletableFuture<Void> ended = new CompletableFuture<>();
                peer.openRequest(id, new Stream.Listener.Adapter() {
                    @Override
                    public void onHeaders(Stream stream, HeadersFrame frame) {
                        response.complete((MetaData.Response) frame.getMetaData());
                        if (frame.isEndStream()) {
                            ended.complete(null);
                        }
                    }

                    @Override
                    public void onData(Stream stream, org.eclipse.jetty.http2.frames.DataFrame frame, org.eclipse.jetty.util.Callback callback) {
                        try {
                            assertFalse(frame.getData().hasRemaining());
                            assertTrue(frame.isEndStream());
                            callback.succeeded();
                            ended.complete(null);
                        } catch (Throwable failure) {
                            callback.failed(failure);
                            ended.completeExceptionally(failure);
                        }
                    }

                    @Override
                    public void onReset(Stream stream, ResetFrame frame) {
                        AssertionError failure = new AssertionError("translated response reset: " + frame);
                        response.completeExceptionally(failure);
                        ended.completeExceptionally(failure);
                    }
                });
                peer.sendUpgradeRequired(id, version);
                MetaData.Response received = response.get(5, TimeUnit.SECONDS);
                assertEquals(426, received.getStatus());
                assertEquals("retained", received.getFields().get("x-end-to-end"));
                assertNull(received.getFields().get("upgrade"));
                assertNull(received.getFields().get("connection"));
                assertNull(received.getFields().get("x-hop"));
                ended.get(5, TimeUnit.SECONDS);
                id += 2;
            }

            peer.exchange(id);
            peer.barrier();
            assertEquals(List.of(1L), List.copyOf(peer.resets));
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void authenticationChallengesReachTheNativePeerInFieldOrder() throws Exception {
        List<String> challenges = List.of("Basic realm=\"one, two\"", "Bearer realm=\"three\"");
        try (Peer peer = new Peer()) {
            int id = 1;
            for (int code : new int[] { 401, 407 }) {
                String field = code == 401 ? "www-authenticate" : "proxy-authenticate";
                CompletableFuture<MetaData.Response> response = new CompletableFuture<>();
                peer.openRequest(id, new Stream.Listener.Adapter() {
                    @Override
                    public void onHeaders(Stream stream, HeadersFrame frame) {
                        response.complete((MetaData.Response) frame.getMetaData());
                    }

                    @Override
                    public void onReset(Stream stream, ResetFrame frame) {
                        response.completeExceptionally(new AssertionError("authentication response reset: " + frame));
                    }
                });
                peer.respond(id, code, fields -> challenges.forEach(value -> fields.addHeader(field, value)));
                MetaData.Response received = response.get(5, TimeUnit.SECONDS);
                assertEquals(code, received.getStatus());
                assertEquals(challenges, received.getFields().getValuesList(field));
                id += 2;
            }

            peer.exchange(id);
            peer.barrier();
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertTrue(peer.resets.isEmpty(), peer.resets.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void singleAndMultipartPartialResponsesReachTheNativePeer() throws Exception {
        try (Peer peer = new Peer()) {
            peer.partialExchange(1, "bytes=0-2", "text/plain", "bytes 0-2/9", "abc");
            peer.partialExchange(3, MULTIPART_RANGE, MULTIPART_TYPE, null, multipartBody());
            peer.exchange(5);
            peer.barrier();

            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertTrue(peer.resets.isEmpty(), peer.resets.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidPartialResponseHeadersResetOnlyTheirStreams() throws Exception {
        try (Peer peer = new Peer()) {
            peer.rejectPartialResponse(1, "bytes=0-2", "text/plain", null, "abc");
            peer.exchange(3);
            peer.rejectPartialResponse(5, "bytes=0-2,6-8", "multipart/byteranges", null, multipartBody());
            peer.exchange(7);
            peer.rejectPartialResponse(9, MULTIPART_RANGE, MULTIPART_TYPE, "bytes 0-2/9", multipartBody());
            peer.exchange(11);
            peer.rejectPartialResponse(13, "bytes=0-2", "text/plain", "bytes 0-2/9", "ab");
            peer.exchange(15);

            String body = multipartBody();
            peer.partialExchange(17, MULTIPART_RANGE, MULTIPART_TYPE, null, body.replace("Content-Range: bytes 0-2/9\r\n", ""));
            peer.partialExchange(19, MULTIPART_RANGE, MULTIPART_TYPE, null, gzip(body.replace("\r\nabc\r\n", "\r\nab\r\n")), "gzip");
            peer.partialExchange(31, MULTIPART_RANGE, MULTIPART_TYPE, null, gzip(body), "gzip");
            peer.exchange(33);
            peer.barrier();

            assertEquals(List.of(1L, 5L, 9L, 13L), List.copyOf(peer.resets));
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertFalse(peer.channel.isClose());
            assertFalse(peer.session.isClosed());
        }
    }

    private static String multipartBody() {
        return "--segments\r\nContent-Type: text/plain\r\nContent-Range: bytes 0-2/9\r\n\r\nabc\r\n" + "--segments\r\nContent-Type: text/plain\r\nContent-Range: bytes 6-8/9\r\n\r\nghi\r\n" + "--segments--\r\n";
    }

    private static byte[] gzip(String body) throws IOException {
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(compressed)) {
            gzip.write(body.getBytes(StandardCharsets.US_ASCII));
        }
        return compressed.toByteArray();
    }

    private final class Peer implements AutoCloseable {
        private final    NetManager                           manager        = new NetManager();
        private final    HTTP2Client                          client         = new HTTP2Client();
        private final    InteropTls                           tls            = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
        private final    Queue<Throwable>                     errors         = new ConcurrentLinkedQueue<>();
        private final    Queue<Long>                          resets         = new ConcurrentLinkedQueue<>();
        private final    Queue<Long>                          sentStreams    = new ConcurrentLinkedQueue<>();
        private final    LinkedBlockingQueue<Long>            pongs          = new LinkedBlockingQueue<>();
        private final    LinkedBlockingQueue<FullHttpRequest> requests       = new LinkedBlockingQueue<>();
        private final    CompletableFuture<NetChannel>        accepted       = new CompletableFuture<>();
        private final    NetChannel                           channel;
        private final    AtomicInteger                        injectedFrames = new AtomicInteger();
        private final    Session                              session;
        private          long                                 ping;
        private volatile boolean                              closing;

        private Peer() throws Exception {
            this(Http2ErrorCode.PROTOCOL_ERROR);
        }

        private Peer(long expectedResetCode) throws Exception {
            try {
                NetListen listen = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    if (this.tls != null) {
                        SslConfig ssl = this.tls.netaConfig(true, "h2");
                        ssl.setProtocols(new String[] { transport });
                        ctx.addLast("tls", limits, new SslDuplex(ssl));
                    }

                    ctx.addLast("frames", limits, new Http2FrameDuplex(true));
                    ctx.addLastEncoder("observe", limits, new ProtoHandler<Http2Frame, Http2Frame>() {
                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event) {
                            if (event.getData() instanceof Http2Frame frame) {
                                injectedFrames.incrementAndGet();
                                context.sendEncoded(frame).onFailed(done -> errors.add(done.getCause()));
                                return false;
                            }
                            return true;
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Http2Frame> src, ProtoSndQueue<Http2Frame> dst) {
                            while (src.hasMore() && dst.hasSlot()) {
                                Http2Frame frame = src.takeMessage();
                                if (frame.streamId() != 0) {
                                    sentStreams.add(frame.streamId());
                                }
                                assertTrue(dst.offerMessage(frame));
                            }
                            return ProtoStatus.Next;
                        }
                    });
                    ctx.addLast("messages", limits, new Http2ObjectDuplex(true));
                    ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                    ctx.addLastDecoder("capture", limits, new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public void onInit(String name, int size, ProtoContext context) {
                            accepted.complete((NetChannel) context.getChannel());
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                requests.add(src.takeMessage());
                            }
                            return ProtoStatus.Next;
                        }

                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event) throws Throwable {
                            if (event.getData() instanceof Http2Frame frame) {
                                context.fireEventSnd(Http2Frame.class, frame);
                                return false;
                            } else if (event.getData() instanceof Http2ResetEvent reset) {
                                if (reset.isRemote() || reset.errorCode() != expectedResetCode) {
                                    errors.add(new AssertionError("unexpected reset for stream " + reset.streamId() + " with code " + reset.errorCode()));
                                }
                                resets.add(reset.streamId());
                            } else if (event.getData() instanceof Http2PongEvent pong) {
                                pongs.add(ByteBuffer.wrap(pong.getData().asByteArray()).getLong());
                            } else if (event.getData() instanceof Http2GoawayEvent && !closing) {
                                errors.add(new AssertionError("unexpected local GOAWAY"));
                            }
                            if (event.getData() instanceof AbstractHttp2Event) {
                                ((AbstractHttp2Event) event.getData()).release();
                                return false;
                            }

                            return true;
                        }

                        @Override
                        public ProtoStatus onError(ProtoContext context, Throwable failure, ProtoExceptionHolder holder) {
                            errors.add(failure);
                            return ProtoStatus.Next;
                        }
                    });
                }, TcpProvider.newConfig());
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
                this.client.connect(ssl, new InetSocketAddress("localhost", listen.getListenPort()), new Session.Listener.Adapter() {
                    @Override
                    public void onFailure(Session session, Throwable failure) {
                        if (!closing) {
                            errors.add(failure);
                        }
                    }

                    @Override
                    public void onGoAway(Session session, GoAwayFrame frame) {
                        if (!closing) {
                            errors.add(new AssertionError("unexpected peer GOAWAY: " + frame));
                        }
                    }
                }, connected);
                this.session = connected.get(5, TimeUnit.SECONDS);
                this.channel = this.accepted.get(5, TimeUnit.SECONDS);
                this.barrier();
            } catch (Exception | Error failure) {
                try {
                    this.close();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void assertRetired() {
            synchronized (this.channel) {
                Http2Context connection = this.channel.findProtoContext(Http2Context.class);
                assertNotNull(connection);
                assertEquals(0, connection.lastStreamId(), "completed exchange retained connection stream records");
            }
        }

        private void sendFrame(Http2Frame frame) throws Exception {
            int before = this.injectedFrames.get();
            this.channel.fireEvent(Http2Frame.class, frame);

            assertTrue(waitUntil(() -> this.injectedFrames.get() > before || !this.errors.isEmpty(), 5000), this.errors.toString());
            assertEquals(before + 1, this.injectedFrames.get());
            assertTrue(this.errors.isEmpty(), this.errors.toString());
        }

        private void respond(int id, int code) throws Exception {
            this.respond(id, code, fields -> {
            });
        }

        private void respond(int id, int code, Consumer<HttpHeaders> headers) throws Exception {
            if (staged) {
                this.channel.sendData(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(code)).streamId(id)).get(5, TimeUnit.SECONDS);
                DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                fields.addHeader("x-admission", "shared-dictionary-value");
                headers.accept(fields);
                this.channel.sendData(fields.streamId(id)).get(5, TimeUnit.SECONDS);
                this.channel.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id)).get(5, TimeUnit.SECONDS);
            } else {
                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(code));
                response.addHeader("x-admission", "shared-dictionary-value");
                headers.accept(response);
                this.channel.sendData(response.streamId(id)).get(5, TimeUnit.SECONDS);
            }
        }

        private void sendUpgradeRequired(int id, HttpVersion sourceVersion) throws Exception {
            if (staged) {
                DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                addUpgradeFields(fields, sourceVersion);
                this.channel.sendData(new DefaultHttpResponse(sourceVersion, HttpStatus.UPGRADE_REQUIRED).streamId(id)).get(5, TimeUnit.SECONDS);
                this.channel.sendData(fields.streamId(id)).get(5, TimeUnit.SECONDS);
                if (sourceVersion.majorVersion() == 1) {
                    this.channel.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id)).get(5, TimeUnit.SECONDS);
                }
            } else {
                FullHttpResponse response = new DefaultFullHttpResponse(sourceVersion, HttpStatus.UPGRADE_REQUIRED);
                addUpgradeFields(response, sourceVersion);
                this.channel.sendData(response.streamId(id)).get(5, TimeUnit.SECONDS);
            }
        }

        private void addUpgradeFields(HttpHeaders fields, HttpVersion sourceVersion) {
            fields.addHeader("x-end-to-end", "retained");
            if (sourceVersion.majorVersion() == 1) {
                fields.addHeader("connection", "Upgrade, X-Hop");
                fields.addHeader("upgrade", "example/2");
                fields.addHeader("x-hop", "remove");
            }
        }

        private void partialExchange(int id, String requestedRange, String contentType, String contentRange, String body) throws Exception {
            this.partialExchange(id, requestedRange, contentType, contentRange, body.getBytes(StandardCharsets.US_ASCII), null);
        }

        private void partialExchange(int id, String requestedRange, String contentType, String contentRange, byte[] expected, String contentEncoding) throws Exception {
            CompletableFuture<MetaData.Response> response = new CompletableFuture<>();
            CompletableFuture<Void> ended = new CompletableFuture<>();
            ByteArrayOutputStream receivedBody = new ByteArrayOutputStream();
            this.openRequest(id, requestedRange, new Stream.Listener.Adapter() {
                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    try {
                        assertEquals(id, stream.getId());
                        assertFalse(frame.isEndStream());
                        assertTrue(response.complete((MetaData.Response) frame.getMetaData()), "duplicate response HEADERS");
                    } catch (Throwable failure) {
                        response.completeExceptionally(failure);
                        ended.completeExceptionally(failure);
                    }
                }

                @Override
                public void onData(Stream stream, DataFrame frame, Callback callback) {
                    try {
                        assertEquals(id, stream.getId());
                        ByteBuffer input = frame.getData();
                        byte[] bytes = new byte[input.remaining()];
                        input.get(bytes);
                        receivedBody.writeBytes(bytes);
                        callback.succeeded();
                        if (frame.isEndStream()) {
                            ended.complete(null);
                        }
                    } catch (Throwable failure) {
                        callback.failed(failure);
                        ended.completeExceptionally(failure);
                    }
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    AssertionError failure = new AssertionError("partial response reset: " + frame);
                    response.completeExceptionally(failure);
                    ended.completeExceptionally(failure);
                }
            });

            this.sendPartialResponse(id, contentType, contentRange, expected, contentEncoding, true);
            MetaData.Response received = response.get(5, TimeUnit.SECONDS);
            assertEquals(206, received.getStatus());
            assertEquals(contentType, received.getFields().get("content-type"));
            assertEquals(contentRange, received.getFields().get("content-range"));
            assertEquals(contentEncoding, received.getFields().get("content-encoding"));
            assertEquals(Integer.toString(expected.length), received.getFields().get("content-length"));
            ended.get(5, TimeUnit.SECONDS);
            assertArrayEquals(expected, receivedBody.toByteArray());
        }

        private void rejectPartialResponse(int id, String requestedRange, String contentType, String contentRange, String body) throws Exception {
            CompletableFuture<ResetFrame> reset = new CompletableFuture<>();
            this.openRequest(id, requestedRange, new Stream.Listener.Adapter() {
                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    reset.completeExceptionally(new AssertionError("invalid 206 emitted response HEADERS on stream " + id));
                }

                @Override
                public void onData(Stream stream, DataFrame frame, Callback callback) {
                    AssertionError failure = new AssertionError("invalid 206 emitted response DATA on stream " + id);
                    callback.failed(failure);
                    reset.completeExceptionally(failure);
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    reset.complete(frame);
                }
            });

            this.sendPartialResponse(id, contentType, contentRange, body.getBytes(StandardCharsets.US_ASCII), null, false);
            ResetFrame received = reset.get(5, TimeUnit.SECONDS);
            assertEquals(id, received.getStreamId());
            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, received.getError());
        }

        private void sendPartialResponse(int id, String contentType, String contentRange, byte[] body, String contentEncoding, boolean sendStagedContent) throws Exception {
            Consumer<HttpHeaders> fields = headers -> {
                headers.addHeader("content-type", contentType);
                headers.addHeader("content-length", Integer.toString(body.length));
                if (contentRange != null) {
                    headers.addHeader("content-range", contentRange);
                }
                if (contentEncoding != null) {
                    headers.addHeader("content-encoding", contentEncoding);
                }
            };

            if (staged) {
                this.channel.sendData(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT).streamId(id)).get(5, TimeUnit.SECONDS);
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                fields.accept(headers);
                this.channel.sendData(headers.streamId(id)).get(5, TimeUnit.SECONDS);
                if (sendStagedContent) {
                    this.channel.sendData(new DefaultLastHttpContent(ByteBuf.wrap(body)).streamId(id)).get(5, TimeUnit.SECONDS);
                }
            } else {
                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT, ByteBuf.wrap(body));
                fields.accept(response);
                this.channel.sendData(response.streamId(id)).get(5, TimeUnit.SECONDS);
            }
        }

        private void openRequest(int id, Stream.Listener listener) throws Exception {
            this.openRequest(id, null, listener);
        }

        private void openRequest(int id, String range, Stream.Listener listener) throws Exception {
            this.openRequest(id, HttpMethod.GET, range, listener);
        }

        private void openRequest(int id, HttpMethod method, String range, Stream.Listener listener) throws Exception {
            HttpFields fields = new HttpFields();
            if (range != null) {
                fields.add("range", range);
            }
            MetaData.Request metadata = new MetaData.Request(method.name(), this.tls == null ? "http" : "https", new HostPortHttpField("localhost"), "/admission", org.eclipse.jetty.http.HttpVersion.HTTP_2, fields, -1);
            FuturePromise<Stream> opened = new FuturePromise<>();
            this.session.newStream(new HeadersFrame(id, metadata, null, true), opened, listener);
            assertEquals(id, opened.get(5, TimeUnit.SECONDS).getId());
            FullHttpRequest request = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(request, this.errors.toString());
            try {
                assertFalse(request.isBad(), request.badReason());
                assertEquals(id, request.streamId());
                assertEquals(method, request.method());
                assertEquals("/admission", request.uri());
                assertEquals(range, request.getString("range"));
            } finally {
                request.release();
            }
        }

        private void exchange(int id) throws Exception {
            CompletableFuture<Void> received = new CompletableFuture<>();
            AtomicInteger informational = new AtomicInteger();
            AtomicInteger finals = new AtomicInteger();
            this.openRequest(id, new Stream.Listener.Adapter() {
                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    try {
                        assertEquals(id, stream.getId());
                        int code = ((MetaData.Response) frame.getMetaData()).getStatus();
                        assertEquals("shared-dictionary-value", frame.getMetaData().getFields().get("x-admission"));
                        if (code < 200) {
                            assertEquals(status, code);
                            assertFalse(frame.isEndStream());
                            informational.incrementAndGet();
                        } else {
                            assertEquals(200, code);
                            finals.incrementAndGet();
                            // A staged response terminates with a separate empty DATA frame.
                            if (frame.isEndStream()) {
                                received.complete(null);
                            }
                        }
                    } catch (Throwable failure) {
                        received.completeExceptionally(failure);
                    }
                }

                @Override
                public void onData(Stream stream, org.eclipse.jetty.http2.frames.DataFrame frame, org.eclipse.jetty.util.Callback callback) {
                    try {
                        assertFalse(frame.getData().hasRemaining());
                        assertTrue(frame.isEndStream());
                        received.complete(null);
                        callback.succeeded();
                    } catch (Throwable failure) {
                        received.completeExceptionally(failure);
                        callback.failed(failure);
                    }
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    received.completeExceptionally(new AssertionError("unexpected reset: " + frame));
                }
            });
            this.respond(id, status);
            if (status < 200) {
                this.respond(id, 200);
            }
            received.get(5, TimeUnit.SECONDS);

            assertEquals(status < 200 ? 1 : 0, informational.get());
            assertEquals(1, finals.get());
        }

        private void pushExchange() throws Exception {
            Map<Integer, CompletableFuture<Void>> ended = new ConcurrentHashMap<>();
            Map<Integer, String> promises = new ConcurrentHashMap<>();
            ended.put(1, new CompletableFuture<>());
            String authority = "127.0.0.1:" + ((InetSocketAddress) this.channel.getLocalAddr()).getPort();
            MetaData.Request metadata = new MetaData.Request("GET", this.tls == null ? "http" : "https", new HostPortHttpField(authority), "/parent", org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields(), -1);
            FuturePromise<Stream> opened = new FuturePromise<>();
            this.session.newStream(new HeadersFrame(metadata, null, true), opened, this.pushListener(1, ended, promises));
            assertEquals(1, opened.get(5, TimeUnit.SECONDS).getId());
            FullHttpRequest request = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(request, this.errors.toString());
            try {
                assertEquals(1, request.streamId());
                assertEquals("/parent", request.uri());
            } finally {
                request.release();
            }
            for (int id : new int[] { 2, 4, 100, 102 }) {
                ended.put(id, new CompletableFuture<>());
                HttpHeaders fields = headers(":method", "GET", ":scheme", this.tls == null ? "http" : "https", ":authority", authority, ":path", "/pushed", "x-admission", "shared-dictionary-value");
                try {
                    this.channel.fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, id, fields));
                } finally {
                    fields.release();
                }
                this.barrier();
                assertEquals("/pushed", promises.get(id), "rejected response must not reserve push id " + id);
                this.respond(id, 200);
                ended.get(id).get(5, TimeUnit.SECONDS);
            }
            this.respond(1, 200);
            ended.get(1).get(5, TimeUnit.SECONDS);
        }

        private Stream.Listener pushListener(int id, Map<Integer, CompletableFuture<Void>> ended, Map<Integer, String> promises) {
            return new Stream.Listener.Adapter() {
                @Override
                public Stream.Listener onPush(Stream stream, PushPromiseFrame frame) {
                    try {
                        assertEquals(1, frame.getStreamId());
                        assertEquals(frame.getPromisedStreamId(), stream.getId());
                        MetaData.Request request = (MetaData.Request) frame.getMetaData();
                        assertEquals("GET", request.getMethod());
                        assertEquals("shared-dictionary-value", frame.getMetaData().getFields().get("x-admission"));
                        assertNotNull(ended.get(frame.getPromisedStreamId()));
                        assertNull(promises.put(frame.getPromisedStreamId(), request.getURI().getPath()));
                        return pushListener(frame.getPromisedStreamId(), ended, promises);
                    } catch (Throwable failure) {
                        errors.add(failure);
                        return null;
                    }
                }

                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    try {
                        assertEquals(id, stream.getId());
                        assertEquals(200, ((MetaData.Response) frame.getMetaData()).getStatus());
                        assertEquals("shared-dictionary-value", frame.getMetaData().getFields().get("x-admission"));
                        if (frame.isEndStream()) {
                            ended.get(id).complete(null);
                        }
                    } catch (Throwable failure) {
                        ended.get(id).completeExceptionally(failure);
                    }
                }

                @Override
                public void onData(Stream stream, org.eclipse.jetty.http2.frames.DataFrame frame, org.eclipse.jetty.util.Callback callback) {
                    try {
                        assertFalse(frame.getData().hasRemaining());
                        assertTrue(frame.isEndStream());
                        ended.get(id).complete(null);
                        callback.succeeded();
                    } catch (Throwable failure) {
                        ended.get(id).completeExceptionally(failure);
                        callback.failed(failure);
                    }
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    ended.get(id).completeExceptionally(new AssertionError("unexpected push reset: " + frame));
                }
            };
        }

        private void barrier() throws Exception {
            long token = ++this.ping;
            this.channel.fireEvent(Http2PingEvent.class, new Http2PingEvent(0, ByteBuf.wrap(ByteBuffer.allocate(8).putLong(token).array())));

            assertTrue(waitUntil(() -> !this.pongs.isEmpty() || !this.errors.isEmpty(), 5000), this.errors.toString());
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertEquals(Long.valueOf(token), this.pongs.poll());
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
                    free(this.requests);
                }
            }
        }
    }
}
