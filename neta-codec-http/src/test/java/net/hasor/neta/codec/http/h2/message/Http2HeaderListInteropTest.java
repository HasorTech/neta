/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.h2.Http2Settings;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.http.HostPortHttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.frames.GoAwayFrame;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.frames.PingFrame;
import org.eclipse.jetty.http2.hpack.HpackEncoder;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2HeaderListInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                result.add(new Object[] { transport, oneSlot });
            }
        }

        return result;
    }

    private final String  transport;
    private final boolean oneSlot;

    public Http2HeaderListInteropTest(String transport, boolean oneSlot) {
        this.transport = transport;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void oversizedRequestsCloseBeforeFollowingDictionaryReferences() throws Exception {
        for (int limit : new int[] { 0, 256, 8192 }) {
            for (boolean fragmented : new boolean[] { false, true }) {
                try (Peer peer = new Peer(limit)) {
                    HttpFields fields = new HttpFields();
                    if (limit > 0) {
                        for (int i = 0; i < (limit == 8192 ? 300 : 1); i++) {
                            fields.add("x-limit", limit == 8192 ? "v" : "a".repeat(256));
                        }
                        fields.add("x-after-limit", "retained");
                    }
                    HpackEncoder encoder = new HpackEncoder();
                    byte[] block = encode(encoder, peer.request(fields));
                    assertTrue(block.length <= limit * 4L + 32, "must exercise the decoded limit");
                    assertTrue(limit != 8192 || block.length < 512);
                    HttpFields following = new HttpFields();
                    following.add("x-after-limit", "retained");
                    byte[] next = encode(encoder, peer.request(following));
                    peer.expectedGoaway = 11;
                    if (fragmented) {
                        peer.write(frame(1, 1, 1, Arrays.copyOf(block, 1)));
                        assertTrue(peer.requests.isEmpty());
                        peer.write(frame(9, 4, 1, Arrays.copyOfRange(block, 1, block.length)), frame(1, 5, 3, next));
                    } else {
                        peer.write(frame(1, 5, 1, block), frame(1, 5, 3, next));
                    }
                    peer.assertRejected(0);
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void oversizedTrailersCloseWithoutPublishingPartialRequests() throws Exception {
        for (boolean fragmented : new boolean[] { false, true }) {
            try (Peer peer = new Peer(256)) {
                HpackEncoder encoder = new HpackEncoder();
                peer.write(frame(1, 4, 1, encode(encoder, peer.request(new HttpFields()))));
                peer.barrier();
                HttpFields trailers = new HttpFields();
                trailers.add("x-limit", "a".repeat(218));
                trailers.add("x-after-limit", "retained");
                byte[] block = encode(encoder, new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, trailers));
                assertTrue(block.length <= 256 * 4 + 32);
                peer.expectedGoaway = 11;
                if (fragmented) {
                    peer.write(frame(1, 1, 1, Arrays.copyOf(block, 1)));
                    peer.write(frame(9, 4, 1, Arrays.copyOfRange(block, 1, block.length)));
                } else {
                    peer.write(frame(1, 5, 1, block));
                }
                peer.assertRejected(1);
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void exactRequestAndTrailerLimitsAllowNativeJettyExchanges() throws Exception {
        try (Peer peer = new Peer(256)) {
            // The four pseudo-fields occupy 175 octets for http and 176 for https, including 32 per field.
            String value = "a".repeat(StringUtils.equals(transport, "TCP") ? 42 : 41);
            for (boolean withTrailers : new boolean[] { false, true }) {
                HttpFields fields = new HttpFields();
                fields.add("x-exact", value);
                FuturePromise<Stream> opened = new FuturePromise<>();
                CompletableFuture<Integer> response = new CompletableFuture<>();
                peer.session.newStream(new HeadersFrame(peer.request(fields), null, !withTrailers), opened, new Stream.Listener.Adapter() {
                    @Override
                    public void onHeaders(Stream stream, HeadersFrame frame) {
                        response.complete(((MetaData.Response) frame.getMetaData()).getStatus());
                    }
                });
                Stream stream = opened.get(5, TimeUnit.SECONDS);
                if (withTrailers) {
                    HttpFields trailers = new HttpFields();
                    trailers.add("x-limit", "b".repeat(217));
                    CompletableFuture<Void> sent = new CompletableFuture<>();
                    stream.headers(new HeadersFrame(stream.getId(), new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, trailers), null, true), Callback.from(() -> sent.complete(null), sent::completeExceptionally));
                    sent.get(5, TimeUnit.SECONDS);
                }
                FullHttpRequest request = peer.requests.poll(5, TimeUnit.SECONDS);
                assertNotNull(request, peer.errors.toString());
                try {
                    assertFalse(request.isBad(), request.badReason());
                    assertEquals(value, request.getString("x-exact"));
                    assertEquals(withTrailers, request.hasTrailingHeaders());
                    if (withTrailers) {
                        assertEquals("b".repeat(217), request.trailingHeaders().getString("x-limit"));
                    }
                    peer.channel.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(request.streamId())).get(5, TimeUnit.SECONDS);
                    assertEquals(Integer.valueOf(200), response.get(5, TimeUnit.SECONDS));
                } finally {
                    request.release();
                }
            }
            peer.barrier();

            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertFalse(peer.channel.isClose());
            assertFalse(peer.session.isClosed());
        }
    }

    private static byte[] encode(HpackEncoder encoder, MetaData metadata) throws Exception {
        ByteBuffer buffer = ByteBuffer.allocate(8192);
        encoder.encode(buffer, metadata);
        return Arrays.copyOf(buffer.array(), buffer.position());
    }

    private static ByteBuffer frame(int type, int flags, int stream, byte[] payload) {
        ByteBuffer buffer = ByteBuffer.allocate(9 + payload.length);
        buffer.put((byte) (payload.length >>> 16)).put((byte) (payload.length >>> 8)).put((byte) payload.length);
        return buffer.put((byte) type).put((byte) flags).putInt(stream).put(payload).flip();
    }

    private final class Peer implements AutoCloseable {
        final NetManager                           manager  = new NetManager();
        final HTTP2Client                          client   = new HTTP2Client();
        final LinkedBlockingQueue<FullHttpRequest> requests = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<GoAwayFrame>     goaways  = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Long>            pongs    = new LinkedBlockingQueue<>();
        final Queue<Throwable>                     errors   = new ConcurrentLinkedQueue<>();
        final CompletableFuture<NetChannel>        accepted = new CompletableFuture<>();
        final InteropTls                           tls;
        NetChannel   channel;
        HTTP2Session session;
        long         ping;
        volatile int     expectedGoaway = -1;
        volatile boolean closing;

        private Peer(int headerLimit) throws Exception {
            this.tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
            try {
                Http2Settings settings = Http2Settings.defaultLocalSettings(true).maxHeaderListSize(headerLimit);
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
                    ctx.addLast("frames", limits, new Http2FrameDuplex(true, settings));
                    ctx.addLast("messages", limits, new Http2ObjectDuplex(true, settings));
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
                        if (!closing && frame.getError() != expectedGoaway) {
                            errors.add(new AssertionError("unexpected GOAWAY: " + frame));
                        } else if (!closing) {
                            // Raw HEADERS bypass Jetty's stream registry. With no open streams Jetty
                            // can disconnect as soon as this callback returns, before Neta sends FIN.
                            try {
                                if (!waitUntil(channel::isOutputClosed, 4000)) {
                                    errors.add(new AssertionError("Neta output did not close after GOAWAY"));
                                }
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                errors.add(interrupted);
                            }
                        }
                        goaways.add(frame);
                    }

                    @Override
                    public void onPing(Session session, PingFrame frame) {
                        if (frame.isReply()) {
                            pongs.add(ByteBuffer.wrap(frame.getPayload()).getLong());
                        }
                    }
                }, connected);
                this.session = (HTTP2Session) connected.get(5, TimeUnit.SECONDS);
                this.channel = this.accepted.get(5, TimeUnit.SECONDS);
                this.barrier();
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private MetaData.Request request(HttpFields fields) {
            return new MetaData.Request("GET", this.tls == null ? "http" : "https", new HostPortHttpField("localhost"), "/a", org.eclipse.jetty.http.HttpVersion.HTTP_2, fields, -1);
        }

        private void barrier() throws Exception {
            long token = ++this.ping;
            this.session.ping(new PingFrame(ByteBuffer.allocate(8).putLong(token).array(), false), Callback.NOOP);
            assertEquals(Long.valueOf(token), this.pongs.poll(5, TimeUnit.SECONDS), this.errors.toString());
        }

        private void write(ByteBuffer... frames) throws Exception {
            // Use Jetty's established TCP/TLS endpoint while bypassing its sender-side field-size guard.
            CompletableFuture<Void> sent = new CompletableFuture<>();
            this.session.getEndPoint().write(Callback.from(() -> sent.complete(null), sent::completeExceptionally), frames);
            sent.get(5, TimeUnit.SECONDS);
        }

        private void assertRejected(int lastStream) throws Exception {
            GoAwayFrame goaway = this.goaways.poll(5, TimeUnit.SECONDS);
            assertNotNull(goaway, this.errors.toString());
            assertEquals(11, goaway.getError());
            assertEquals(lastStream, goaway.getLastStreamId());
            assertTrue(waitUntil(() -> this.session.getEndPoint().isInputShutdown() || !this.session.getEndPoint().isOpen(), 5000), this.errors.toString());
            assertTrue(this.channel.isClose());
            this.channel.close().get(5, TimeUnit.SECONDS);
            assertTrue(this.requests.isEmpty());
            if (!this.errors.isEmpty()) {
                AssertionError failure = new AssertionError("Unexpected error after header-list rejection");
                this.errors.forEach(failure::addSuppressed);
                throw failure;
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
                    free(this.requests);
                }
            }
        }
    }
}
