/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.interop;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocket13FrameDecoder;
import io.netty.handler.codec.http.websocketx.WebSocket13FrameEncoder;
import io.netty.handler.codec.http2.*;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.ReferenceCountUtil;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoPartitionControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2WebSocketClientCloseInteropTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    private final String transport;

    public Http2WebSocketClientCloseInteropTest(String transport) {
        this.transport = transport;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseEndsOnlyTheClientStream() throws Exception {
        verifyClose(65535, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientInitiatedCloseEndsNormally() throws Exception {
        verifyLocalClose(65535, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientInitiatedCloseWaitsForCredit() throws Exception {
        verifyLocalClose(0, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientInitiatedCloseWaitsForRemainingCredit() throws Exception {
        verifyLocalClose(1, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void simultaneousCloseCannotOvertakeBlockedClientClose() throws Exception {
        verifyLocalClose(0, true);
    }

    private void verifyLocalClose(int window, boolean simultaneous) throws Exception {
        try (Peer peer = new Peer(window)) {
            Http2FrameStream stream = peer.open(true);
            Http2FrameStream sibling = peer.open(true);
            AbstractWebSocketMessage close = new AbstractWebSocketMessage() {
                {
                    initMessage(WebSocketMessage.FINAL_SEQUENCE, ByteBuf.wrap(new byte[] { 3, (byte) 232 }));
                }

                @Override
                public WebSocketOpcode type() {
                    return WebSocketOpcode.CLOSE;
                }

                @Override
                protected void recycle() {
                }
            };
            close.streamId(stream.id());
            var sent = peer.channel.sendData(close);
            if (simultaneous) {
                peer.sendFrame(stream, new CloseWebSocketFrame(1000, "done"), true);
            }
            if (window < 65535) {
                peer.barrier();
                if (window == 0) {
                    assertTrue(peer.frames.isEmpty(), "CLOSE and END must wait for credit");
                } else {
                    Http2StreamFrame prefix = peer.take(stream);
                    try {
                        assertInstanceOf(Http2DataFrame.class, prefix, String.valueOf(prefix));
                        assertEquals(1, ((Http2DataFrame) prefix).content().readableBytes());
                        assertFalse(((Http2DataFrame) prefix).isEndStream());
                    } finally {
                        peer.frames.add(prefix);
                    }
                }
                if (window == 0) {
                    peer.open(false);
                }
                peer.write(new DefaultHttp2SettingsFrame(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(65535)));
            }
            sent.get(5, TimeUnit.SECONDS);
            peer.readClose(stream, 1000, simultaneous);
            if (!simultaneous) {
                peer.sendFrame(stream, new CloseWebSocketFrame(1000, "done"), true);
                Http2StreamFrame end = peer.take(stream);
                try {
                    assertInstanceOf(Http2DataFrame.class, end, "normal handshake must not RESET: " + end);
                    assertTrue(((Http2DataFrame) end).isEndStream());
                    assertEquals(0, ((Http2DataFrame) end).content().readableBytes());
                } finally {
                    ReferenceCountUtil.release(end);
                }
            }
            peer.barrier();
            synchronized (peer.channel) {
                assertFalse(peer.partitions.contains(PartitionKey.newKey(stream.id())));
                assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling.id())));
            }
            peer.exchange(sibling, "survives-local-close");
            peer.open(false);

            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertTrue(peer.frames.isEmpty(), "no duplicate END or late RESET");
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void normalCloseWaitsForCredit() throws Exception {
        verifyClose(0, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void protocolErrorClosesOnlyTheClientStream() throws Exception {
        verifyClose(65535, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void protocolCloseWaitsForCredit() throws Exception {
        verifyClose(0, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void partialMaskedCloseWaitsForRemainingCredit() throws Exception {
        verifyClose(1, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseAndEndStreamArriveTogether() throws Exception {
        verifyClose(65535, false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseAndEndStreamWaitForReplyCredit() throws Exception {
        verifyClose(0, false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void truncatedEndDoesNotDiscardAFlowBlockedCloseReply() throws Exception {
        verifyClose(0, false, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void truncatedEndDoesNotDiscardAFlowBlockedProtocolClose() throws Exception {
        verifyClose(0, true, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void truncatedEndDoesNotDiscardAPartiallySentCloseReply() throws Exception {
        verifyClose(1, false, true, true);
    }

    private void verifyClose(int window, boolean malformed) throws Exception {
        verifyClose(window, malformed, false);
    }

    private void verifyClose(int window, boolean malformed, boolean peerEnded) throws Exception {
        verifyClose(window, malformed, peerEnded, false);
    }

    private void verifyClose(int window, boolean malformed, boolean peerEnded, boolean truncatedAfterClose) throws Exception {
        try (Peer peer = new Peer(window)) {
            Http2FrameStream stream = peer.open(true);
            Http2FrameStream sibling = peer.open(true);
            if (malformed) {
                peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(new byte[] { (byte) 0x88, 1 })).stream(stream));
            } else {
                peer.sendFrame(stream, new CloseWebSocketFrame(1000, "done"), peerEnded && !truncatedAfterClose);
            }
            if (truncatedAfterClose) {
                peer.barrier();
                peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(new byte[] { (byte) 0x81 }), true).stream(stream));
            }
            if (window < 65535) {
                if (window == 0) {
                    peer.barrier();
                    assertTrue(peer.frames.isEmpty(), "a flow-blocked CLOSE must not be discarded by RESET");
                } else {
                    Http2StreamFrame prefix = peer.take(stream);
                    boolean retained = false;

                    try {
                        assertInstanceOf(Http2DataFrame.class, prefix, String.valueOf(prefix));
                        assertEquals(1, ((Http2DataFrame) prefix).content().readableBytes());
                        assertFalse(((Http2DataFrame) prefix).isEndStream());
                        peer.frames.add(prefix);
                        retained = true;
                    } finally {
                        if (!retained) {
                            ReferenceCountUtil.release(prefix);
                        }
                    }
                }
                if (window == 0) {
                    peer.open(false);
                }
                peer.write(new DefaultHttp2SettingsFrame(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(65535)));
            }
            peer.readClose(stream, malformed ? 1002 : 1000);
            if (malformed && !peerEnded) {
                Http2StreamFrame reset = peer.take(stream);
                try {
                    assertInstanceOf(Http2ResetFrame.class, reset, String.valueOf(reset));
                    assertEquals(Http2Error.CANCEL.code(), ((Http2ResetFrame) reset).errorCode());
                } finally {
                    ReferenceCountUtil.release(reset);
                }
            } else if (!peerEnded) {
                peer.write(new DefaultHttp2DataFrame(Unpooled.EMPTY_BUFFER, true).stream(stream));
            }
            peer.barrier();
            synchronized (peer.channel) {
                assertFalse(peer.partitions.contains(PartitionKey.newKey(stream.id())), "completed stream partition must retire");
                assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling.id())));
            }
            peer.exchange(sibling, "survives-close");
            peer.open(false);
            peer.exchange(peer.open(true), "new-websocket");

            assertFalse(peer.channel.isClose());
            assertTrue(peer.remote.isActive());
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertTrue(peer.frames.isEmpty(), "unexpected trailing peer frames");
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetDiscardsAFlowBlockedClientClose() throws Exception {
        try (Peer peer = new Peer(0)) {
            Http2FrameStream stream = peer.open(true);
            Http2FrameStream sibling = peer.open(true);
            peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(new byte[] { (byte) 0x88, 1 })).stream(stream));
            peer.barrier();
            assertTrue(peer.frames.isEmpty());
            peer.write(new DefaultHttp2ResetFrame(Http2Error.CANCEL).stream(stream));
            peer.barrier();
            synchronized (peer.channel) {
                assertFalse(peer.partitions.contains(PartitionKey.newKey(stream.id())));
            }
            peer.write(new DefaultHttp2SettingsFrame(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(65535)));
            peer.barrier();
            assertTrue(peer.frames.isEmpty(), "canceled output must not reappear after credit recovery");
            peer.exchange(sibling, "survives-reset");
            peer.open(false);
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCloseReleasesAFlowBlockedClientClose() throws Exception {
        try (Peer peer = new Peer(0)) {
            Http2FrameStream stream = peer.open(true);
            peer.open(true);
            peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(new byte[] { (byte) 0x88, 1 })).stream(stream));
            peer.barrier();
            assertTrue(peer.frames.isEmpty());
            peer.remote.close().sync();
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void endStreamWithoutCloseTerminatesTheClientStream() throws Exception {
        verifyAbnormalEnd(new byte[0]);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void endStreamWithTruncatedFrameTerminatesTheClientStream() throws Exception {
        verifyAbnormalEnd(new byte[] { (byte) 0x81 });
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void finalMessageIsDeliveredBeforeAbnormalEnd() throws Exception {
        verifyAbnormalEnd(new byte[] { (byte) 0x81, 1, 'A' }, "A");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completeMessageBeforeTruncatedFrameIsNotDiscarded() throws Exception {
        verifyAbnormalEnd(new byte[] { (byte) 0x81, 1, 'A', (byte) 0x81 }, "A");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unfinishedFragmentedMessageIsReleasedAtEndStream() throws Exception {
        verifyAbnormalEnd(new byte[] { 1, 1, 'A' });
    }

    private void verifyAbnormalEnd(byte[] bytes) throws Exception {
        verifyAbnormalEnd(bytes, null);
    }

    private void verifyAbnormalEnd(byte[] bytes, String expectedMessage) throws Exception {
        try (Peer peer = new Peer(65535)) {
            Http2FrameStream stream = peer.open(true);
            Http2FrameStream sibling = peer.open(true);
            peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(bytes), true).stream(stream));
            if (expectedMessage != null) {
                assertEquals(stream.id() + ":" + expectedMessage, peer.messages.poll(5, TimeUnit.SECONDS));
            }
            Http2StreamFrame reset = peer.take(stream);
            try {
                assertInstanceOf(Http2ResetFrame.class, reset, String.valueOf(reset));
                assertEquals(Http2Error.CANCEL.code(), ((Http2ResetFrame) reset).errorCode());
            } finally {
                ReferenceCountUtil.release(reset);
            }
            peer.barrier();
            synchronized (peer.channel) {
                assertFalse(peer.partitions.contains(PartitionKey.newKey(stream.id())), "unexpected END_STREAM must retire the WebSocket partition");
            }
            peer.exchange(sibling, "survives-eof");
            peer.open(false);

            assertTrue(peer.messages.isEmpty(), "incomplete messages must not escape aggregation");
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    private final class Peer implements AutoCloseable {
        final long                                  allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        final NetManager                            manager     = new NetManager();
        final NioEventLoopGroup                     eventLoop   = new NioEventLoopGroup(1);
        final LinkedBlockingQueue<Http2StreamFrame> frames      = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Long>             pongs       = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Long>             handshakes  = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<String>           messages    = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Integer>          responses   = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Throwable>        errors      = new LinkedBlockingQueue<>();
        final CompletableFuture<Channel>            accepted    = new CompletableFuture<>();
        NetChannel            channel;
        ProtoPartitionControl partitions;
        Channel               listener;
        Channel               remote;
        int                   streamId = 1;
        long                  ping;

        private Peer(int receiveWindow) throws Exception {
            InteropTls tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
            try {
                this.listener = new ServerBootstrap().group(this.eventLoop).channel(NioServerSocketChannel.class).childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel socket) {
                        if (tls != null) {
                            SSLEngine engine = tls.serverContext.createSSLEngine();
                            engine.setUseClientMode(false);
                            SSLParameters params = engine.getSSLParameters();
                            params.setProtocols(new String[] { transport });
                            params.setApplicationProtocols(new String[] { "h2" });
                            engine.setSSLParameters(params);
                            socket.pipeline().addLast(new SslHandler(engine));
                        }
                        io.netty.handler.codec.http2.Http2Settings settings = new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(receiveWindow);
                        settings.put((char) 8, Long.valueOf(1));
                        socket.pipeline().addLast(Http2FrameCodecBuilder.forServer().initialSettings(settings).build());
                        socket.pipeline().addLast(new Http2ChannelDuplexHandler() {
                            @Override
                            public void channelRead(ChannelHandlerContext context, Object value) {
                                if (value instanceof Http2StreamFrame) {
                                    frames.add((Http2StreamFrame) value);
                                } else {
                                    if (value instanceof Http2PingFrame && ((Http2PingFrame) value).ack()) {
                                        pongs.add(((Http2PingFrame) value).content());
                                    }
                                    if (value instanceof Http2GoAwayFrame) {
                                        errors.add(new AssertionError("unexpected GOAWAY: " + value));
                                    }
                                    ReferenceCountUtil.release(value);
                                }
                            }

                            @Override
                            public void exceptionCaught(ChannelHandlerContext context, Throwable failure) {
                                errors.add(failure);
                            }
                        });
                        accepted.complete(socket);
                    }
                }).bind("127.0.0.1", 0).sync().channel();
                int port = ((InetSocketAddress) this.listener.localAddress()).getPort();
                this.channel = this.manager.connectSync(new InetSocketAddress("localhost", port), stack -> {
                    if (tls != null) {
                        SslConfig ssl = tls.netaConfig(false, "h2");
                        ssl.setProtocols(new String[] { transport });
                        ssl.setPeerHost("localhost");
                        ssl.setEndpointAlgorithm("HTTPS");
                        stack.addLast("tls", new SslDuplex(ssl));
                    }

                    stack.nextDuplex("frames", new Http2FrameDuplex(false))//
                            .nextDuplex("objects", new Http2ObjectDuplex(false))//
                            .nextPartition("streams", new Http2ObjectPartitionSelector(), parts -> {
                                this.partitions = parts.control();
                                Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                                parts.policy(policy).byDefault(ctx -> ctx.addLast("lifecycle", new Http2ObjectStreamManager(parts.control(), policy))).byInitializer(ctx -> {
                                    ctx.nextRouteAsStatic("route", "http", routes -> {
                                        var control = routes.control();
                                        routes.branchByInitializer("http", leaf -> {
                                            leaf.addLast("upgrade", new WebSocketClientUpgradeRouteDuplex(control, WebSocketVersion.V13, "ws"));
                                            leaf.addLastDecoder("aggregate", new HttpResponseAggregator(1024));
                                        }).branchByInitializer("ws", leaf -> {
                                            leaf.addLast("ws-frames", new WebSocketFrameDuplex(WebSocketVersion.V13));
                                            leaf.addLast("ws-messages", new WebSocketMessageDuplex(true, 1024));
                                        });
                                    });
                                    ctx.addLastDecoder("application", new ProtoHandler<HttpObject, Object>() {
                                        @Override
                                        public boolean onEvent(ProtoContext context, SoEvent event) {
                                            if (event.getData() instanceof WebSocketHandshakeEvent) {
                                                handshakes.add(((WebSocketHandshakeEvent) event.getData()).streamId());
                                            }
                                            return true;
                                        }

                                        @Override
                                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                                            while (src.hasMore()) {
                                                HttpObject value = src.takeMessage();
                                                try {
                                                    if (value instanceof WebSocketMessage message) {
                                                        assertEquals(WebSocketOpcode.TEXT, message.type());
                                                        byte[] bytes = new byte[message.content().readableBytes()];
                                                        message.content().getBytes(0, bytes);
                                                        messages.add(message.streamId() + ":" + new String(bytes, StandardCharsets.UTF_8));
                                                    } else {
                                                        assertInstanceOf(FullHttpResponse.class, value, String.valueOf(value));
                                                        responses.add(((FullHttpResponse) value).status().code());
                                                    }
                                                } finally {
                                                    value.release();
                                                }
                                            }
                                            return ProtoStatus.Next;
                                        }

                                        @Override
                                        public ProtoStatus onError(ProtoContext context, Throwable failure, ProtoExceptionHolder holder) {
                                            errors.add(failure);
                                            return ProtoStatus.Next;
                                        }
                                    });
                                });
                            });
                }, TcpProvider.newConfig());
                this.remote = this.accepted.get(5, TimeUnit.SECONDS);
                barrier();
                if (tls != null) {
                    assertEquals(transport, this.remote.pipeline().get(SslHandler.class).engine().getSession().getProtocol());
                    synchronized (this.channel) {
                        SslContext state = this.channel.findProtoContext(SslContext.class);
                        assertEquals(transport, state.getProtocol());
                        assertEquals("h2", state.getApplicationProtocol());
                    }
                }
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private Http2FrameStream open(boolean websocket) throws Exception {
            int id = this.streamId;
            this.streamId += 2;
            String authority = "localhost:" + ((InetSocketAddress) this.listener.localAddress()).getPort();
            FullHttpRequest request;
            if (websocket) {
                request = WebSocketUtils.createHttp2Handshake(WebSocketVersion.V13, (StringUtils.equals(transport, "TCP") ? "ws://" : "wss://") + authority + "/socket");
            } else {
                request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/following", ByteBuf.EMPTY);
                request.scheme(StringUtils.equals(transport, "TCP") ? "http" : "https");
                request.setHeader(HttpHeaderNames.HOST, authority);
            }
            request.streamId(id);
            this.channel.sendData(request).get(5, TimeUnit.SECONDS);
            Http2StreamFrame frame = this.frames.poll(5, TimeUnit.SECONDS);
            assertNotNull(frame, "request headers missing: " + this.errors);
            Http2FrameStream stream = frame.stream();
            try {
                assertInstanceOf(Http2HeadersFrame.class, frame, String.valueOf(frame));
                Http2HeadersFrame headers = (Http2HeadersFrame) frame;
                assertEquals(id, stream.id());
                assertEquals(websocket ? "CONNECT" : "GET", headers.headers().method().toString());
                assertEquals(!websocket, headers.isEndStream());
                if (websocket) {
                    assertEquals("websocket", headers.headers().get(":protocol").toString());
                    assertEquals("13", headers.headers().get("sec-websocket-version").toString());
                    assertEquals(StringUtils.equals(transport, "TCP") ? "http" : "https", headers.headers().scheme().toString());
                    assertFalse(headers.headers().contains("connection"));
                    assertFalse(headers.headers().contains("upgrade"));
                    assertFalse(headers.headers().contains("sec-websocket-key"));
                }
            } finally {
                ReferenceCountUtil.release(frame);
            }
            write(new DefaultHttp2HeadersFrame(new DefaultHttp2Headers().status("200"), !websocket).stream(stream));
            if (websocket) {
                assertEquals(Long.valueOf(id), this.handshakes.poll(5, TimeUnit.SECONDS));
            } else {
                assertEquals(Integer.valueOf(200), this.responses.poll(5, TimeUnit.SECONDS));
            }
            return stream;
        }

        private void exchange(Http2FrameStream stream, String text) throws Exception {
            sendFrame(stream, new TextWebSocketFrame(text));
            assertEquals(stream.id() + ":" + text, this.messages.poll(5, TimeUnit.SECONDS));
            this.channel.sendData(WebSocketUtils.textMessage(ByteBuf.wrap(text.getBytes(StandardCharsets.UTF_8))).streamId(stream.id())).get(5, TimeUnit.SECONDS);
            EmbeddedChannel decoder = new EmbeddedChannel(new WebSocket13FrameDecoder(true, false, 1024));
            try {
                TextWebSocketFrame message;
                while ((message = decoder.readInbound()) == null) {
                    Http2StreamFrame frame = take(stream);
                    try {
                        assertInstanceOf(Http2DataFrame.class, frame, String.valueOf(frame));
                        assertFalse(((Http2DataFrame) frame).isEndStream());
                        decoder.writeInbound(((Http2DataFrame) frame).content().retain());
                    } finally {
                        ReferenceCountUtil.release(frame);
                    }
                }
                try {
                    assertEquals(text, message.text());
                } finally {
                    message.release();
                }
                assertNull(decoder.readInbound());
            } finally {
                decoder.finishAndReleaseAll();
            }
        }

        private void readClose(Http2FrameStream stream, int status) throws Exception {
            readClose(stream, status, true);
        }

        private void readClose(Http2FrameStream stream, int status, boolean waitForEnd) throws Exception {
            EmbeddedChannel decoder = new EmbeddedChannel(new WebSocket13FrameDecoder(true, false, 1024));
            CloseWebSocketFrame close = null;

            try {
                boolean ended = false;
                while (waitForEnd ? !ended : close == null) {
                    Http2StreamFrame frame = take(stream);
                    try {
                        assertInstanceOf(Http2DataFrame.class, frame, "CLOSE must precede stream termination: " + frame);
                        Http2DataFrame data = (Http2DataFrame) frame;
                        ended = data.isEndStream();
                        if (!waitForEnd) {
                            assertFalse(ended, "local CLOSE must wait for acknowledgment");
                        }
                        decoder.writeInbound(data.content().retain());
                    } finally {
                        ReferenceCountUtil.release(frame);
                    }
                    if (close == null) {
                        close = decoder.readInbound();
                    }
                }

                assertNotNull(close);
                assertEquals(status, close.statusCode());
                assertNull(decoder.readInbound());
            } finally {
                if (close != null) {
                    close.release();
                }
                decoder.finishAndReleaseAll();
            }
        }

        private void sendFrame(Http2FrameStream stream, io.netty.handler.codec.http.websocketx.WebSocketFrame frame) throws Exception {
            sendFrame(stream, frame, false);
        }

        private void sendFrame(Http2FrameStream stream, io.netty.handler.codec.http.websocketx.WebSocketFrame frame, boolean end) throws Exception {
            EmbeddedChannel encoder = new EmbeddedChannel(new WebSocket13FrameEncoder(false));
            try {
                encoder.writeOutbound(frame);
                io.netty.buffer.ByteBuf encoded;
                while ((encoded = encoder.readOutbound()) != null) {
                    write(new DefaultHttp2DataFrame(encoded, end && encoder.outboundMessages().isEmpty()).stream(stream));
                }
            } finally {
                encoder.finishAndReleaseAll();
            }
        }

        private Http2StreamFrame take(Http2FrameStream stream) throws Exception {
            Http2StreamFrame frame = this.frames.poll(5, TimeUnit.SECONDS);
            assertNotNull(frame, "stream=" + stream.id() + ", errors=" + this.errors);
            if (frame.stream().id() != stream.id()) {
                int actual = frame.stream().id();
                ReferenceCountUtil.release(frame);
                fail("unexpected stream=" + actual + ", expected=" + stream.id());
            }
            return frame;
        }

        private void write(Object value) throws Exception {
            this.remote.writeAndFlush(value).get(5, TimeUnit.SECONDS);
        }

        private void barrier() throws Exception {
            write(new DefaultHttp2PingFrame(++this.ping));
            assertEquals(Long.valueOf(this.ping), this.pongs.poll(5, TimeUnit.SECONDS));
        }

        @Override
        public void close() throws Exception {
            try {
                if (this.remote != null) {
                    this.remote.close().sync();
                }
                if (this.listener != null) {
                    this.listener.close().sync();
                }
            } finally {
                this.eventLoop.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
                this.manager.shutdown();
                Http2StreamFrame frame;
                while ((frame = this.frames.poll()) != null)
                    ReferenceCountUtil.release(frame);
                assertEquals(this.allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "all native client buffers must be released");
            }
        }
    }
}
