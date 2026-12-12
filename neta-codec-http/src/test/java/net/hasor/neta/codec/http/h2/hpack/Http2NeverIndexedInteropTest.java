/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.hpack;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2Frame;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.http.HostPortHttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http.PreEncodedHttpField;
import org.eclipse.jetty.http.compression.NBitIntegerDecoder;
import org.eclipse.jetty.http2.Flags;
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

@ParameterizedClass(name = "transport={0},oneSlot={1},staged={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2NeverIndexedInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean staged : new boolean[] { false, true }) {
                    result.add(new Object[] { transport, oneSlot, staged });
                }
            }
        }

        return result;
    }

    private final String  transport;
    private final boolean oneSlot;
    private final boolean staged;

    public Http2NeverIndexedInteropTest(String transport, boolean oneSlot, boolean staged) {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.staged = staged;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ordinaryFieldsRemainReadableAcrossSharedDictionary() throws Exception {
        try (Peer peer = new Peer()) {
            for (boolean trailers : new boolean[] { false, true }) {
                for (int i = 0; i < 3; i++) {
                    peer.exchange("x-private-example", "repeat-value", false, trailers);
                }
            }
            peer.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void neverIndexedInitialFieldsSurviveAggregationAndCopy() throws Exception {
        assertForwarding("x-private-example", "repeat-value", false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void neverIndexedTrailersSurviveAggregationAndCopy() throws Exception {
        assertForwarding("x-private-example", "repeat-value", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void neverIndexedStaticNamesSurviveAggregationAndCopy() throws Exception {
        assertForwarding("content-type", "text/plain", false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void neverIndexedCookieSurvivesJoiningAndForwarding() throws Exception {
        assertForwarding("cookie", "private=two", false, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void controlDataSensitivitySurvivesNativeReceiveAndResponseSend() throws Exception {
        try (Peer peer = new Peer()) {
            for (boolean sensitive : new boolean[] { true, false, true, false }) {
                ByteBuffer block = ByteBuffer.wrap(peer.exchangeControlData(sensitive));
                while ((block.get(block.position()) & 0xe0) == 0x20)
                    integer(block, 5);
                assertEquals(sensitive, (block.get(block.position()) & 0xf0) == 0x10, "outgoing :status sensitivity");
            }
            peer.assertHealthy();
        }
    }

    private void assertForwarding(String name, String value, boolean trailers) throws Exception {
        assertForwarding(name, value, trailers, false);
    }

    private void assertForwarding(String name, String value, boolean trailers, boolean joinCookie) throws Exception {
        try (Peer peer = new Peer()) {
            List<byte[]> blocks = new ArrayList<>();
            // Complete every exchange before checking representations, including a warmed exact match.
            blocks.add(peer.exchange(name, value, true, trailers, joinCookie));
            peer.exchange(name, value, false, trailers, joinCookie);
            blocks.add(peer.exchange(name, value, true, trailers, joinCookie));
            blocks.add(peer.exchange(name, value, true, trailers, joinCookie));
            peer.exchange("x-following", "dictionary-still-valid", false, false);
            peer.assertHealthy();
            List<String> lost = new ArrayList<>();
            for (int i = 0; i < blocks.size(); i++) {
                byte[] block = blocks.get(i);
                ByteBuffer cursor = ByteBuffer.wrap(block);

                while (cursor.hasRemaining() && (cursor.get(cursor.position()) & 0xe0) == 0x20) {
                    integer(cursor, 5);
                }
                if (!trailers) {
                    skipField(cursor); // Jetty independently verifies the preceding :status value.
                }
                assertTrue(cursor.hasRemaining());
                if ((cursor.get() & 0xf0) != 0x10) {
                    lost.add("exchange " + i + ": " + java.util.HexFormat.of().formatHex(block));
                }
            }
            assertTrue(lost.isEmpty(), "never-indexed lost: " + lost);
        }
    }

    private static int integer(ByteBuffer cursor, int prefix) {
        NBitIntegerDecoder decoder = new NBitIntegerDecoder();
        decoder.setPrefix(prefix);
        int value = decoder.decodeInt(cursor);
        assertTrue(value >= 0, "complete non-negative HPACK integer required");
        return value;
    }

    private static void skipField(ByteBuffer cursor) {
        int first = cursor.get(cursor.position()) & 255;
        if ((first & 0x80) != 0) {
            integer(cursor, 7);
            return;
        }

        if (integer(cursor, (first & 0x40) != 0 ? 6 : 4) == 0) {
            skipString(cursor);
        }
        skipString(cursor);
    }

    private static void skipString(ByteBuffer cursor) {
        int length = integer(cursor, 7);
        assertTrue(length <= cursor.remaining(), "complete HPACK string required");
        cursor.position(cursor.position() + length);
    }

    /** Jetty owns the stream and frame encoding; only this field's HPACK representation is supplied. */
    private static final class NeverIndexedField extends PreEncodedHttpField {
        private final byte[]        name;
        private final byte[]        value;
        private final AtomicInteger writes = new AtomicInteger();

        private NeverIndexedField(String name, String value) {
            // Keep Jetty's exact-match lookup from bypassing putTo after the real field is warmed.
            super("x-wire-placeholder", value);
            this.name = name.getBytes(StandardCharsets.US_ASCII);
            this.value = value.getBytes(StandardCharsets.US_ASCII);
            assertTrue(this.name.length < 127 && this.value.length < 127);
        }

        @Override
        public void putTo(ByteBuffer buffer, org.eclipse.jetty.http.HttpVersion version) {
            assertEquals(org.eclipse.jetty.http.HttpVersion.HTTP_2, version);
            buffer.put((byte) 0x10).put((byte) this.name.length).put(this.name).put((byte) this.value.length).put(this.value);
            this.writes.incrementAndGet();
        }
    }

    private final class Peer implements AutoCloseable {
        final NetManager                           manager     = new NetManager();
        final HTTP2Client                          client      = new HTTP2Client();
        final InteropTls                           tls         = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
        final Queue<Throwable>                     errors      = new ConcurrentLinkedQueue<>();
        final LinkedBlockingQueue<FullHttpRequest> requests    = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Http2Frame>      sentHeaders = new LinkedBlockingQueue<>();
        final CompletableFuture<NetChannel>        accepted    = new CompletableFuture<>();
        NetChannel channel;
        Session    session;
        volatile boolean closing;

        private Peer() throws Exception {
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
                    ctx.addLastEncoder("wire", limits, (ProtoHandler<Http2Frame, Http2Frame>) (context, src, dst) -> {
                        while (src.hasMore() && dst.hasSlot()) {
                            Http2Frame frame = src.takeMessage();
                            if (frame.type() == FrameType.HEADERS.getType()) {
                                byte[] copy = Arrays.copyOfRange(frame.payload(), frame.payloadOffset(), frame.payloadOffset() + frame.payloadLength());
                                sentHeaders.add(new Http2Frame(frame.type(), frame.flags(), frame.streamId(), copy));
                            }
                            assertTrue(dst.offerMessage(frame));
                        }
                        return ProtoStatus.Next;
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
                            errors.add(new AssertionError("unexpected GOAWAY: " + frame));
                        }
                    }
                }, connected);
                this.session = connected.get(5, TimeUnit.SECONDS);
                this.channel = this.accepted.get(5, TimeUnit.SECONDS);
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private byte[] exchange(String name, String value, boolean sensitive, boolean trailers) throws Exception {
            return this.exchange(name, value, sensitive, trailers, false);
        }

        private byte[] exchangeControlData(boolean sensitive) throws Exception {
            HttpFields fields = new HttpFields();
            List<NeverIndexedField> literals = new ArrayList<>();
            MetaData metadata;
            if (sensitive) {
                for (String[] field : new String[][] { { ":method", "GET" }, { ":path", "/" }, { ":scheme", this.tls == null ? "http" : "https" }, { ":authority", "localhost" } }) {
                    NeverIndexedField literal = new NeverIndexedField(field[0], field[1]);
                    literals.add(literal);
                    fields.add(literal);
                }
                // Supply the control literals once; Jetty still owns the native stream and framing.
                metadata = new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
            } else {
                metadata = new MetaData.Request("GET", this.tls == null ? "http" : "https", new HostPortHttpField("localhost"), "/", org.eclipse.jetty.http.HttpVersion.HTTP_2, fields, -1);
            }

            CompletableFuture<Integer> received = new CompletableFuture<>();
            AtomicInteger receivedStatus = new AtomicInteger();
            FuturePromise<Stream> opened = new FuturePromise<>();
            this.session.newStream(new HeadersFrame(metadata, null, true), opened, new Stream.Listener.Adapter() {
                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    if (frame.getMetaData() instanceof MetaData.Response) {
                        receivedStatus.set(((MetaData.Response) frame.getMetaData()).getStatus());
                    }
                    if (frame.isEndStream()) {
                        received.complete(receivedStatus.get());
                    }
                }

                @Override
                public void onData(Stream stream, DataFrame frame, Callback callback) {
                    if (frame.getData().hasRemaining()) {
                        received.completeExceptionally(new AssertionError("unexpected body"));
                    }
                    if (frame.isEndStream()) {
                        received.complete(receivedStatus.get());
                    }
                    callback.succeeded();
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    received.completeExceptionally(new AssertionError("unexpected reset: " + frame));
                }
            });
            Stream stream = opened.get(5, TimeUnit.SECONDS);

            FullHttpRequest request = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(request, this.errors.toString());
            DefaultHttpRequest copied;
            try {
                assertFalse(request.isBad(), request.badReason());
                assertEquals(HttpMethod.GET, request.method());
                assertEquals("/", request.uri());
                assertEquals(sensitive, request.isMethodSensitive());
                assertEquals(sensitive, request.isUriSensitive());
                for (NeverIndexedField literal : literals)
                    assertEquals(1, literal.writes.get());
                copied = new DefaultHttpRequest(request);
            } finally {
                request.release();
            }
            try {
                assertEquals(sensitive, copied.isMethodSensitive());
                assertEquals(sensitive, copied.isUriSensitive());
                assertEquals("/", copied.uri());
            } finally {
                copied.release();
            }

            DefaultHttpResponse source = new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
            source.status(HttpStatus.OK, sensitive).streamId(stream.getId());
            DefaultHttpResponse response = new DefaultHttpResponse(source);
            source.release();
            if (staged) {
                this.channel.sendData(response).get(5, TimeUnit.SECONDS);
                this.channel.sendData(new DefaultLastHttpHeaders().streamId(stream.getId())).get(5, TimeUnit.SECONDS);
                this.channel.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(stream.getId())).get(5, TimeUnit.SECONDS);
            } else {
                this.channel.sendData(new DefaultFullHttpResponse(response, ByteBuf.EMPTY)).get(5, TimeUnit.SECONDS);
            }
            assertEquals(Integer.valueOf(200), received.get(5, TimeUnit.SECONDS));

            // The application response has completed. Inspect the encoded header block from the same stream.
            Http2Frame header = this.sentHeaders.poll(5, TimeUnit.SECONDS);
            assertNotNull(header);
            assertEquals(stream.getId(), header.streamId());
            assertTrue((header.flags() & Flags.END_HEADERS) != 0);
            return header.payload();
        }

        private byte[] exchange(String name, String value, boolean sensitive, boolean trailers, boolean joinCookie) throws Exception {
            HttpFields fields = new HttpFields();
            String expected = joinCookie ? "public=one; " + value : value;
            if (joinCookie) {
                fields.add("cookie", "public=one");
            }
            NeverIndexedField literal = sensitive ? new NeverIndexedField(name, value) : null;
            if (literal != null) {
                fields.add(literal);
            } else {
                fields.add(name, value);
            }
            MetaData.Request metadata = new MetaData.Request("GET", this.tls == null ? "http" : "https", new HostPortHttpField("localhost"), "/", org.eclipse.jetty.http.HttpVersion.HTTP_2, trailers ? new HttpFields() : fields, -1);

            CompletableFuture<String> received = new CompletableFuture<>();
            AtomicReference<String> receivedValue = new AtomicReference<>();
            FuturePromise<Stream> opened = new FuturePromise<>();
            this.session.newStream(new HeadersFrame(metadata, null, !trailers), opened, new Stream.Listener.Adapter() {
                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    if (frame.getMetaData() instanceof MetaData.Response) {
                        if (((MetaData.Response) frame.getMetaData()).getStatus() != 200) {
                            received.completeExceptionally(new AssertionError("unexpected response status"));
                        }
                    }
                    String fieldValue = frame.getMetaData().getFields().get(name);
                    if (fieldValue != null) {
                        receivedValue.set(fieldValue);
                    }
                    if (frame.isEndStream()) {
                        received.complete(receivedValue.get());
                    }
                }

                @Override
                public void onData(Stream stream, DataFrame frame, Callback callback) {
                    if (frame.getData().hasRemaining()) {
                        received.completeExceptionally(new AssertionError("unexpected response body"));
                    }
                    if (frame.isEndStream()) {
                        received.complete(receivedValue.get());
                    }
                    callback.succeeded();
                }

                @Override
                public void onReset(Stream stream, ResetFrame frame) {
                    received.completeExceptionally(new AssertionError("unexpected reset: " + frame));
                }
            });
            Stream stream = opened.get(5, TimeUnit.SECONDS);
            if (trailers) {
                CompletableFuture<Void> sent = new CompletableFuture<>();
                stream.headers(new HeadersFrame(stream.getId(), new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields), null, true), Callback.from(() -> sent.complete(null), sent::completeExceptionally));
                sent.get(5, TimeUnit.SECONDS);
            }

            FullHttpRequest request = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(request, this.errors.toString());
            FullHttpResponse response;
            try {
                assertFalse(request.isBad(), request.badReason());
                assertEquals(expected, (trailers ? request.trailingHeaders() : request).getString(name));
                if (literal != null) {
                    assertEquals(1, literal.writes.get(), "Jetty must actually write the supplied never-indexed literal");
                }
                HttpHeaders source = trailers ? request.trailingHeaders() : request;
                response = new DefaultFullHttpResponse(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK), ByteBuf.EMPTY, source);
                response.streamId(request.streamId());
                response.removeHeader(HttpHeaderNames.HOST);
                response.removeHeader("x-forwarded-proto");
            } finally {
                request.release();
            }
            if (staged) {
                try {
                    this.channel.sendData(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(response.streamId())).get(5, TimeUnit.SECONDS);
                    this.channel.sendData(new DefaultLastHttpHeaders().appendHeaders(response).streamId(response.streamId())).get(5, TimeUnit.SECONDS);
                    if (response.hasTrailingHeaders()) {
                        this.channel.sendData(new DefaultTrailerHttpHeaders().appendHeaders(response.trailingHeaders()).streamId(response.streamId())).get(5, TimeUnit.SECONDS);
                    }
                    this.channel.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(response.streamId())).get(5, TimeUnit.SECONDS);
                } finally {
                    response.release();
                }
            } else {
                this.channel.sendData(response).get(5, TimeUnit.SECONDS);
            }
            assertEquals(expected, received.get(5, TimeUnit.SECONDS), this.errors.toString());

            Http2Frame initial = this.sentHeaders.poll(5, TimeUnit.SECONDS);
            assertNotNull(initial);
            assertEquals(stream.getId(), initial.streamId());
            assertTrue((initial.flags() & Flags.END_HEADERS) != 0);
            if (!trailers) {
                return initial.payload();
            }

            Http2Frame terminal = this.sentHeaders.poll(5, TimeUnit.SECONDS);
            assertNotNull(terminal);
            assertEquals(stream.getId(), terminal.streamId());
            assertEquals(Flags.END_HEADERS | Flags.END_STREAM, terminal.flags());
            return terminal.payload();
        }

        private void assertHealthy() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertTrue(this.requests.isEmpty());
            assertTrue(this.sentHeaders.isEmpty());
            assertFalse(this.channel.isClose());
            assertFalse(this.session.isClosed());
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
