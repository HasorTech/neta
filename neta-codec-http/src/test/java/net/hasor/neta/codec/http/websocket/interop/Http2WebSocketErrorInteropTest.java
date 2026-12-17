/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.interop;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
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
public class Http2WebSocketErrorInteropTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    private final String transport;

    public Http2WebSocketErrorInteropTest(String transport) {
        this.transport = transport;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nonminimalLengthClosesOnlyTheOffendingStream() throws Exception {
        verify(new byte[] { (byte) 0x82, (byte) 0xfe, 0, 125 }, 1002, false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fragmentedControlClosesOnlyTheOffendingStream() throws Exception {
        verify(new byte[] { 9, (byte) 0x80 }, 1002, false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void incompleteCloseCodeClosesOnlyTheOffendingStream() throws Exception {
        verify(new byte[] { (byte) 0x88, (byte) 0x81 }, 1002, false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerSplitAcrossDataFramesClosesOnlyTheOffendingStream() throws Exception {
        verify(new byte[] { (byte) 0x82, (byte) 0xfe, 0, 125 }, 1002, false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void upstreamHeaderFailureReleasesTheIncompleteMessage() throws Exception {
        verify(new byte[] { (byte) 0x88, (byte) 0x81 }, 1002, true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unexpectedContinuationClosesOnlyTheOffendingStream() throws Exception {
        verify(new byte[] { (byte) 0x80, (byte) 0x80, 1, 2, 3, 4 }, 1002, false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidUtf8ClosesOnlyTheOffendingStream() throws Exception {
        verify(new byte[] { (byte) 0x81, (byte) 0x82, 0, 0, 0, 0, (byte) 0xc0, (byte) 0xaf }, 1007, false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void protocolCloseWaitsForStreamCreditBeforeTerminating() throws Exception {
        verifyCloseCredit(0, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void partiallyWrittenProtocolCloseWaitsForRemainingCredit() throws Exception {
        verifyCloseCredit(1, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void repeatedProtocolErrorsDoNotDiscardThePendingClose() throws Exception {
        verifyCloseCredit(0, true);
    }

    private void verifyCloseCredit(int window, boolean repeat) throws Exception {
        try (Peer peer = new Peer(window)) {
            Http2FrameStream broken = peer.open(true);
            Http2FrameStream sibling = peer.open(true);
            peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(new byte[] { (byte) 0x88, (byte) 0x81 })).stream(broken));
            peer.barrier();
            if (window == 0) {
                assertTrue(peer.frames.isEmpty(), "RESET must not discard the flow-blocked CLOSE");
            } else {
                Http2StreamFrame prefix = peer.take(broken);
                boolean retained = false;

                try {
                    assertInstanceOf(Http2DataFrame.class, prefix);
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
            if (repeat) {
                peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(new byte[] { 9, (byte) 0x80 })).stream(broken));
                peer.barrier();
                assertTrue(peer.frames.isEmpty(), "a repeated error must not cancel the pending CLOSE");
            }
            peer.write(new DefaultHttp2SettingsFrame(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(65535)));
            peer.barrier();
            io.netty.handler.codec.http.websocketx.WebSocketFrame close = peer.message(broken);
            try {
                assertInstanceOf(CloseWebSocketFrame.class, close);
                assertEquals(1002, ((CloseWebSocketFrame) close).statusCode());
            } finally {
                close.release();
            }
            Http2StreamFrame reset = peer.take(broken);
            try {
                assertInstanceOf(Http2ResetFrame.class, reset, String.valueOf(reset));
                assertEquals(Http2Error.CANCEL.code(), ((Http2ResetFrame) reset).errorCode());
            } finally {
                ReferenceCountUtil.release(reset);
            }
            peer.echo(sibling, "after-credit");
            peer.open(false);
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseUsesAnOrderlyEndStreamRatherThanReset() throws Exception {
        verifyPeerClose(65535);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseWaitsForCreditBeforeItsOrderlyEndStream() throws Exception {
        verifyPeerClose(0);
    }

    private void verifyPeerClose(int window) throws Exception {
        try (Peer peer = new Peer(window)) {
            Http2FrameStream stream = peer.open(true);
            Http2FrameStream sibling = peer.open(true);
            peer.sendFrame(stream, new CloseWebSocketFrame(1000, "done"));
            if (window == 0) {
                peer.barrier();
                assertTrue(peer.frames.isEmpty(), "close reply must wait for credit");

                peer.open(false);
                peer.write(new DefaultHttp2SettingsFrame(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(65535)));
            }
            EmbeddedChannel decoder = new EmbeddedChannel(new WebSocket13FrameDecoder(false, false, 1024));
            boolean ended = false;

            try {
                while (!ended) {
                    Http2StreamFrame frame = peer.take(stream);
                    try {
                        assertInstanceOf(Http2DataFrame.class, frame, "a completed close handshake must use END_STREAM: " + frame);
                        Http2DataFrame data = (Http2DataFrame) frame;
                        ended = data.isEndStream();
                        decoder.writeInbound(data.content().retain());
                    } finally {
                        ReferenceCountUtil.release(frame);
                    }
                }
                CloseWebSocketFrame close = decoder.readInbound();
                assertNotNull(close);
                try {
                    assertEquals(1000, close.statusCode());
                } finally {
                    close.release();
                }
                assertNull(decoder.readInbound());
            } finally {
                decoder.finishAndReleaseAll();
            }
            peer.write(new DefaultHttp2DataFrame(Unpooled.EMPTY_BUFFER, true).stream(stream));
            peer.barrier();
            peer.echo(sibling, "after-orderly-close");
            peer.open(false);
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetDiscardsQueuedMessagesWithoutResurrectingThemAfterCreditReturns() throws Exception {
        verifyQueuedReset(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetDiscardsTheFlowBlockedProtocolClose() throws Exception {
        verifyQueuedReset(true);
    }

    private void verifyQueuedReset(boolean closing) throws Exception {
        try (Peer peer = new Peer(0)) {
            Http2FrameStream canceled = peer.open(true);
            Http2FrameStream sibling = peer.open(true);
            if (closing) {
                peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(new byte[] { (byte) 0x88, (byte) 0x81 })).stream(canceled));
            } else {
                peer.sendText(canceled, "cancel-this-queued-echo", true);
            }
            peer.barrier();
            assertTrue(peer.frames.isEmpty(), "zero window must block the echo");
            peer.write(new DefaultHttp2ResetFrame(Http2Error.CANCEL).stream(canceled));
            peer.barrier();
            synchronized (peer.channel) {
                assertFalse(peer.partitions.contains(PartitionKey.newKey(canceled.id())));
                assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling.id())));
            }
            peer.write(new DefaultHttp2SettingsFrame(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(65535)));
            peer.barrier();
            assertTrue(peer.frames.isEmpty(), "credit recovery must not resurrect canceled output");
            peer.echo(sibling, "still-usable");
            peer.open(false);
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCloseReleasesMessagesQueuedBehindZeroCredit() throws Exception {
        verifyConnectionClose(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCloseReleasesTheFlowBlockedProtocolClose() throws Exception {
        verifyConnectionClose(true);
    }

    private void verifyConnectionClose(boolean closing) throws Exception {
        try (Peer peer = new Peer(0)) {
            Http2FrameStream first = peer.open(true);
            Http2FrameStream second = peer.open(true);
            if (closing) {
                peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(new byte[] { (byte) 0x88, (byte) 0x81 })).stream(first));
            } else {
                peer.sendText(first, "queued-on-first", true);
            }
            peer.sendText(second, "queued-on-second", true);
            peer.barrier();
            assertTrue(peer.frames.isEmpty(), "zero window must block both echoes");

            peer.open(false);
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    private void verify(byte[] malformedPrefix, int closeCode, boolean fragmented, boolean split) throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream broken = peer.open(true);
            Http2FrameStream sibling = peer.open(true);
            peer.echo(sibling, "before-error");
            if (fragmented) {
                peer.sendText(broken, "unfinished-message", false);
                peer.barrier();
                assertTrue(peer.frames.isEmpty(), "an unfinished message must not reach the echo application");
            }
            // Malformed WebSocket bytes are deliberate; Netty owns the HTTP/2 wire protocol.
            if (split) {
                for (int i = 0; i < malformedPrefix.length; i++) {
                    peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(new byte[] { malformedPrefix[i] })).stream(broken));
                    if (i + 1 < malformedPrefix.length) {
                        peer.barrier();
                        assertTrue(peer.frames.isEmpty(), "valid incomplete header must wait for its remaining bytes");
                    }
                }
            } else {
                peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(malformedPrefix)).stream(broken));
            }
            io.netty.handler.codec.http.websocketx.WebSocketFrame close = peer.message(broken);
            try {
                assertInstanceOf(CloseWebSocketFrame.class, close, String.valueOf(close));
                assertEquals(closeCode, ((CloseWebSocketFrame) close).statusCode());
            } finally {
                close.release();
            }
            Http2StreamFrame reset = peer.take(broken);
            try {
                assertInstanceOf(Http2ResetFrame.class, reset, String.valueOf(reset));
                assertEquals(Http2Error.CANCEL.code(), ((Http2ResetFrame) reset).errorCode());
            } finally {
                ReferenceCountUtil.release(reset);
            }
            peer.barrier();
            synchronized (peer.channel) {
                assertFalse(peer.partitions.contains(PartitionKey.newKey(broken.id())), "failed stream partition must be retired");
                assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling.id())), "sibling partition must stay active");
            }
            peer.echo(sibling, "after-error");
            peer.open(false);
            peer.echo(peer.open(true), "following-websocket");
            peer.barrier();

            assertTrue(peer.remote.isActive());
            assertFalse(peer.channel.isClose());
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertTrue(peer.frames.isEmpty(), "unexpected trailing frame");
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void defaultExtendedConnectAuthorizationDenialUsesForbidden() throws Exception {
        verifyAuthorizationDenial(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitExtendedConnectMethodNotAllowedPreservesApplicationAllow() throws Exception {
        verifyAuthorizationDenial(true);
    }

    private void verifyAuthorizationDenial(boolean explicit) throws Exception {
        WebSocketHandshakeAuthorizer authorizer = (scope, request, reply) -> {
            if (!StringUtils.equals(request.requestPath(), "/reject")) {
                reply.accept();
            } else if (explicit) {
                DefaultHttpHeaders allowed = new DefaultHttpHeaders();
                allowed.setHeader(HttpHeaderNames.ALLOW, "GET");
                try {
                    reply.reject(HttpStatus.METHOD_NOT_ALLOWED, allowed, null);
                } finally {
                    allowed.release();
                }
            } else {
                reply.reject();
            }
        };
        try (Peer peer = new Peer(65535, authorizer)) {
            peer.rejectExtendedConnect(explicit ? "405" : "403", explicit ? "GET" : null);
            peer.open(false, "/reject");
            peer.echo(peer.open(true), "accepted-on-the-same-connection");
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            assertTrue(peer.remote.isActive());
        }
    }

    private final class Peer implements AutoCloseable {
        final    long                                  allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        final    NetManager                            manager     = new NetManager();
        final    NioEventLoopGroup                     eventLoop   = new NioEventLoopGroup(1);
        final    LinkedBlockingQueue<Http2StreamFrame> frames      = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Long>             pongs       = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Throwable>        errors      = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Boolean>          settings    = new LinkedBlockingQueue<>();
        volatile NetChannel                            channel;
        volatile ProtoPartitionControl                 partitions;
        Channel remote;
        long    ping;

        private Peer() throws Exception {
            this(65535);
        }

        private Peer(int receiveWindow) throws Exception {
            this(receiveWindow, (scope, request, reply) -> reply.accept());
        }

        private Peer(int receiveWindow, WebSocketHandshakeAuthorizer authorizer) throws Exception {
            InteropTls tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
            try {
                NetListen listener = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> {
                    this.channel = (NetChannel) stack.getChannel();
                    if (tls != null) {
                        SslConfig ssl = tls.netaConfig(true, "h2");
                        ssl.setProtocols(new String[] { transport });
                        stack.addLast("tls", new SslDuplex(ssl));
                    }

                    stack.nextDuplex("frames", new Http2FrameDuplex(true))//
                            .nextDuplex("objects", new Http2ObjectDuplex(true))//
                            .nextPartition("streams", new Http2ObjectPartitionSelector(), parts -> {
                                this.partitions = parts.control();
                                Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                                parts.policy(policy).byDefault(ctx -> ctx.addLast("lifecycle", new Http2ObjectStreamManager(parts.control(), policy))).byInitializer(ctx -> {
                                    ctx.nextRouteAsStatic("route", "http", routes -> {
                                        var control = routes.control();
                                        routes.branchByInitializer("http", leaf -> {
                                            leaf.addLast("upgrade", new WebSocketServerUpgradeRouteDuplex(control, WebSocketVersion.V13, "ws", authorizer));
                                            leaf.addLastDecoder("aggregate", new HttpRequestAggregator(1024));
                                            leaf.addLastDecoder("http", new ProtoHandler<FullHttpRequest, Object>() {
                                                @Override
                                                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                                                    while (src.hasMore()) {
                                                        FullHttpRequest request = src.takeMessage();
                                                        try {
                                                            context.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.EMPTY).streamId(request.streamId()));
                                                        } finally {
                                                            request.release();
                                                        }
                                                    }
                                                    return ProtoStatus.Next;
                                                }
                                            });
                                        }).branchByInitializer("ws", leaf -> {
                                            leaf.addLast("ws-frames", new WebSocketFrameDuplex(WebSocketVersion.V13));
                                            leaf.addLast("ws-messages", new WebSocketMessageDuplex(true, 1024));
                                            leaf.addLastDecoder("echo", new ProtoHandler<WebSocketMessage, Object>() {
                                                @Override
                                                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                                                    while (src.hasMore()) {
                                                        WebSocketMessage message = src.takeMessage();
                                                        try {
                                                            context.sendData(WebSocketUtils.textMessage(message.content().copy()).streamId(message.streamId()));
                                                        } finally {
                                                            message.release();
                                                        }
                                                    }
                                                    return ProtoStatus.Next;
                                                }
                                            });
                                        });
                                    });
                                });
                            });
                }, TcpProvider.newConfig());
                this.remote = new Bootstrap().group(this.eventLoop).channel(NioSocketChannel.class).handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel socket) {
                        if (tls != null) {
                            SSLEngine engine = tls.clientContext.createSSLEngine("localhost", listener.getListenPort());
                            engine.setUseClientMode(true);
                            SSLParameters params = engine.getSSLParameters();
                            params.setProtocols(new String[] { transport });
                            params.setApplicationProtocols(new String[] { "h2" });
                            params.setEndpointIdentificationAlgorithm("HTTPS");
                            engine.setSSLParameters(params);
                            socket.pipeline().addLast(new SslHandler(engine));
                        }
                        socket.pipeline().addLast(Http2FrameCodecBuilder.forClient().initialSettings(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(receiveWindow)).build());
                        socket.pipeline().addLast(new Http2ChannelDuplexHandler() {
                            @Override
                            public void channelRead(ChannelHandlerContext context, Object value) {
                                if (value instanceof Http2StreamFrame) {
                                    frames.add((Http2StreamFrame) value);
                                } else {
                                    if (value instanceof Http2SettingsFrame) {
                                        Long enabled = ((Http2SettingsFrame) value).settings().get((char) 8);
                                        if (enabled != null) {
                                            settings.add(enabled == 1);
                                        }
                                    }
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
                    }
                }).connect("localhost", listener.getListenPort()).sync().channel();
                assertEquals(Boolean.TRUE, this.settings.poll(5, TimeUnit.SECONDS));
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

        private void rejectExtendedConnect(String status, String allow) throws Exception {
            Http2FrameStream stream = this.openStream(true, "/reject");
            Http2StreamFrame frame = this.take(stream);
            boolean ended;
            try {
                Http2HeadersFrame headers = assertInstanceOf(Http2HeadersFrame.class, frame);
                assertEquals(status, headers.headers().status().toString(), () -> "Allow: " + headers.headers().get(HttpHeaderNames.ALLOW));
                CharSequence advertised = headers.headers().get(HttpHeaderNames.ALLOW);
                assertEquals(allow, advertised == null ? null : advertised.toString());
                ended = headers.isEndStream();
            } finally {
                ReferenceCountUtil.release(frame);
            }
            if (!ended) {
                Http2StreamFrame terminal = this.take(stream);
                try {
                    Http2DataFrame data = assertInstanceOf(Http2DataFrame.class, terminal);
                    assertEquals(0, data.content().readableBytes());
                    assertTrue(data.isEndStream());
                } finally {
                    ReferenceCountUtil.release(terminal);
                }
            }
        }

        private Http2FrameStream open(boolean websocket) throws Exception {
            return this.open(websocket, websocket ? "/socket" : "/following");
        }

        private Http2FrameStream open(boolean websocket, String path) throws Exception {
            Http2FrameStream stream = this.openStream(websocket, path);
            Http2StreamFrame response = take(stream);
            try {
                assertInstanceOf(Http2HeadersFrame.class, response, String.valueOf(response));
                assertEquals("200", ((Http2HeadersFrame) response).headers().status().toString());
                assertEquals(!websocket, ((Http2HeadersFrame) response).isEndStream());
            } finally {
                ReferenceCountUtil.release(response);
            }
            return stream;
        }

        private Http2FrameStream openStream(boolean websocket, String path) throws Exception {
            Http2FrameStream stream = this.remote.pipeline().get(Http2ChannelDuplexHandler.class).newStream();
            io.netty.handler.codec.http2.Http2Headers fields = new DefaultHttp2Headers().method(websocket ? "CONNECT" : "GET").scheme(StringUtils.equals(transport, "TCP") ? "http" : "https").authority("localhost").path(path);
            if (websocket) {
                fields.add(":protocol", "websocket").add(HttpHeaderNames.SEC_WEBSOCKET_VERSION, "13");
            }
            this.write(new DefaultHttp2HeadersFrame(fields, !websocket).stream(stream));
            return stream;
        }

        private void echo(Http2FrameStream stream, String text) throws Exception {
            sendText(stream, text, true);
            io.netty.handler.codec.http.websocketx.WebSocketFrame response = message(stream);
            try {
                assertInstanceOf(TextWebSocketFrame.class, response, String.valueOf(response));
                assertEquals(text, ((TextWebSocketFrame) response).text());
            } finally {
                response.release();
            }
        }

        private void sendText(Http2FrameStream stream, String text, boolean fin) throws Exception {
            sendFrame(stream, new TextWebSocketFrame(fin, 0, text));
        }

        private void sendFrame(Http2FrameStream stream, io.netty.handler.codec.http.websocketx.WebSocketFrame frame) throws Exception {
            EmbeddedChannel encoder = new EmbeddedChannel(new WebSocket13FrameEncoder(true));
            try {
                encoder.writeOutbound(frame);
                io.netty.buffer.ByteBuf encoded;
                while ((encoded = encoder.readOutbound()) != null)
                    write(new DefaultHttp2DataFrame(encoded).stream(stream));
            } finally {
                encoder.finishAndReleaseAll();
            }
        }

        private io.netty.handler.codec.http.websocketx.WebSocketFrame message(Http2FrameStream stream) throws Exception {
            EmbeddedChannel decoder = new EmbeddedChannel(new WebSocket13FrameDecoder(false, false, 1024));
            try {
                while (true) {
                    Http2StreamFrame frame = take(stream);
                    try {
                        assertInstanceOf(Http2DataFrame.class, frame, "expected WebSocket DATA: " + frame);
                        decoder.writeInbound(((Http2DataFrame) frame).content().retain());
                    } finally {
                        ReferenceCountUtil.release(frame);
                    }
                    io.netty.handler.codec.http.websocketx.WebSocketFrame message = decoder.readInbound();
                    if (message != null) {
                        return message;
                    }
                }
            } finally {
                decoder.finishAndReleaseAll();
            }
        }

        private Http2StreamFrame take(Http2FrameStream stream) throws Exception {
            Http2StreamFrame frame = this.frames.poll(5, TimeUnit.SECONDS);
            assertNotNull(frame, "stream=" + stream.id() + ", errors=" + this.errors);
            if (frame.stream().id() != stream.id()) {
                ReferenceCountUtil.release(frame);
                fail("unexpected stream=" + frame.stream().id() + ", expected=" + stream.id());
            }
            return frame;
        }

        private void write(Object frame) throws Exception {
            this.remote.writeAndFlush(frame).get(5, TimeUnit.SECONDS);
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
            } finally {
                this.eventLoop.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
                this.manager.shutdown();
                Http2StreamFrame frame;
                while ((frame = this.frames.poll()) != null)
                    ReferenceCountUtil.release(frame);
                assertEquals(this.allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "all native connection buffers must be released");
            }
        }
    }
}
