/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.stream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http2.*;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.ReferenceCountUtil;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoPartitionControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ConnectServerInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> values = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true })
                values.add(new Object[] { transport, oneSlot });
        }

        return values;
    }

    private final String  transport;
    private final boolean oneSlot;

    public Http2ConnectServerInteropTest(String transport, boolean oneSlot) {
        this.transport = transport;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fullAndStagedSuccessesAllowBinaryDataAfterTheClientHalfCloses() throws Exception {
        for (int status : new int[] { 200, 204, 205 }) {
            for (boolean staged : new boolean[] { false, true }) {
                try (Peer peer = new Peer()) {
                    Http2FrameStream stream = peer.connect(null, status, staged);
                    peer.finishTunnel(stream);
                    peer.followingRequest();
                    peer.healthy();
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverHalfCloseStillAcceptsClientTunnelData() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect(null, 200, false);
            byte[] output = new byte[] { 0, -1, 2 };
            ByteBuf retained = ByteBuf.wrap(output);
            peer.send(new DefaultLastHttpContent(retained).streamId(stream.id()));
            peer.nativeContent(stream.id(), output, true);
            assertEquals(0, retained.refCnt());
            byte[] input = new byte[] { 3, 0, -1 };
            peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(input), true).stream(stream));
            peer.content(stream.id(), input, true);
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectMapsEndStreamToTcpFinAndKeepsTheHttp2Connection() throws Exception {
        try (Peer peer = new Peer(); ServerSocket listener = new ServerSocket(); Socket relay = new Socket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            String authority = "127.0.0.1:" + listener.getLocalPort();
            Http2FrameStream stream = peer.request(null, authority);
            relay.connect(listener.getLocalSocketAddress(), 5000);
            relay.setSoTimeout(5000);
            try (Socket target = listener.accept()) {
                target.setSoTimeout(5000);
                peer.acceptTunnel(stream, 200, false);

                byte[] upstream = new byte[] { 0, -1, 13, 10, 72, 84, 84, 80 };
                peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(upstream), true).stream(stream));
                forwardToTcpUntilEndStream(peer, stream.id(), relay);
                assertArrayEquals(upstream, target.getInputStream().readAllBytes());

                // The target can still send its reply after observing the proxy's FIN.
                byte[] downstream = new byte[] { 1, 0, -1, 13, 10 };
                target.getOutputStream().write(downstream);
                target.shutdownOutput();
                byte[] tail = relay.getInputStream().readAllBytes();
                peer.send(new DefaultLastHttpContent(ByteBuf.wrap(tail)).streamId(stream.id()));
                peer.nativeContent(stream.id(), downstream, true);
            }
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectMapsResetBetweenTcpAndHttp2WithoutInterruptingASibling() throws Exception {
        try (Peer peer = new Peer(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            String authority = "127.0.0.1:" + listener.getLocalPort();
            for (boolean tcpResets : new boolean[] { true, false }) {
                Http2FrameStream tunnel = peer.request(null, authority);
                try (Socket relay = new Socket()) {
                    relay.connect(listener.getLocalSocketAddress(), 5000);
                    relay.setSoTimeout(5000);
                    try (Socket target = listener.accept()) {
                        target.setSoTimeout(5000);
                        peer.acceptTunnel(tunnel, 200, false);
                        Http2FrameStream sibling = peer.beginFollowingRequest();
                        if (tcpResets) {
                            target.setSoLinger(true, 0);
                            target.close();
                            assertThrows(SocketException.class, () -> relay.getInputStream().read());

                            peer.channel.fireEvent(Http2ResetEvent.class, new Http2ResetEvent(tunnel.id(), Http2ErrorCode.CONNECT_ERROR));
                            assertEquals(Http2ErrorCode.CONNECT_ERROR, peer.frame(Http2ResetFrame.class, tunnel.id()).errorCode());
                        } else {
                            peer.write(new DefaultHttp2ResetFrame(Http2ErrorCode.CANCEL).stream(tunnel));
                            peer.aborted(tunnel.id());

                            relay.setSoLinger(true, 0);
                            relay.close();
                            assertThrows(SocketException.class, () -> target.getInputStream().read());
                        }

                        peer.send(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.EMPTY).streamId(sibling.id()));
                        peer.finishFollowingRequest(sibling);
                    }
                }
            }
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectResetsEveryTcpTargetOnAnHttp2ConnectionError() throws Exception {
        try (Peer peer = new Peer(); ServerSocket listener = new ServerSocket(); Socket first = new Socket(); Socket second = new Socket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            String authority = "127.0.0.1:" + listener.getLocalPort();
            Http2FrameStream firstTunnel = peer.request(null, authority);
            first.connect(listener.getLocalSocketAddress(), 5000);
            try (Socket firstTarget = listener.accept()) {
                peer.acceptTunnel(firstTunnel, 200, false);
                Http2FrameStream secondTunnel = peer.request(null, authority);
                second.connect(listener.getLocalSocketAddress(), 5000);
                try (Socket secondTarget = listener.accept()) {
                    peer.acceptTunnel(secondTunnel, 200, false);
                    firstTarget.setSoTimeout(5000);
                    secondTarget.setSoTimeout(5000);
                    assertNotEquals(firstTarget.getPort(), secondTarget.getPort());

                    peer.write(new DefaultHttp2GoAwayFrame(Http2ErrorCode.INTERNAL_ERROR));
                    assertEquals(Http2ErrorCode.INTERNAL_ERROR, peer.peerConnectionError.get(5, TimeUnit.SECONDS));
                    for (Socket backend : List.of(first, second)) {
                        backend.setSoLinger(true, 0);
                        backend.close();
                    }

                    assertThrows(SocketException.class, () -> firstTarget.getInputStream().read());
                    assertThrows(SocketException.class, () -> secondTarget.getInputStream().read());
                    peer.channel.close().get(5, TimeUnit.SECONDS);
                    peer.remote.closeFuture().get(5, TimeUnit.SECONDS);
                }
            }
        }
    }

    private static void forwardToTcpUntilEndStream(Peer peer, int streamId, Socket relay) throws Exception {
        boolean ended;
        do {
            HttpObject message = peer.take(streamId);
            try {
                HttpContent content = assertInstanceOf(HttpContent.class, message);
                assertFalse(content.isBad(), content.badReason());
                relay.getOutputStream().write(content.content().asByteArray());
                ended = content instanceof LastHttpContent;
            } finally {
                message.release();
            }
        } while (!ended);
        relay.shutdownOutput();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requestLengthDoesNotLimitTheEstablishedTunnel() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect("0", 200, false);
            peer.finishTunnel(stream);
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionStateTracksTunnelUntilBothDirectionsClose() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect(null, 200, false);
            synchronized (peer.channel) {
                Http2Context state = peer.channel.findProtoContext(Http2Context.class);
                assertTrue(state.streams().stream().anyMatch(Http2StreamStatus::isTunnelEstablished));
            }
            peer.finishTunnel(stream);
            synchronized (peer.channel) {
                Http2Context state = peer.channel.findProtoContext(Http2Context.class);
                assertTrue(state.streams().isEmpty());
            }
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectedRequestTrailersResetOnlyTheTunnelAndPreserveTheDictionary() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect(null, 200, false);
            peer.write(new DefaultHttp2HeadersFrame(new DefaultHttp2Headers().add("x-connect-dictionary", "rejected-trailer"), true).stream(stream));
            Http2ResetFrame reset = peer.frame(Http2ResetFrame.class, stream.id());
            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
            peer.aborted(stream.id());
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unsuccessfulConnectRetainsOrdinaryResponseFraming() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.request(null);
            ByteBuf body = ByteBuf.wrap(new byte[] { 'n', 'o' });
            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.FORBIDDEN, body);
            response.setHeader("content-length", "2");
            peer.send(response.streamId(stream.id()));
            Http2HeadersFrame headers = peer.frame(Http2HeadersFrame.class, stream.id());
            assertEquals("403", headers.headers().status().toString());
            assertEquals("2", headers.headers().get("content-length").toString());
            peer.nativeContent(stream.id(), new byte[] { 'n', 'o' }, true);
            assertEquals(0, body.refCnt());
            peer.write(new DefaultHttp2DataFrame(Unpooled.EMPTY_BUFFER, true).stream(stream));
            peer.content(stream.id(), new byte[0], true);
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localPushIsRejectedWithoutBreakingTheTunnel() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect(null, 200, false);
            DefaultHttpHeaders fields = new DefaultHttpHeaders();
            fields.addHeader(":method", "GET");
            fields.addHeader(":scheme", "https");
            fields.addHeader(":authority", "localhost");
            fields.addHeader(":path", "/pushed");
            try {
                peer.channel.fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(stream.id(), 2, fields));
            } finally {
                fields.release();
            }
            Throwable rejected = peer.errors.poll(5, TimeUnit.SECONDS);
            assertInstanceOf(SoRcvException.class, rejected, String.valueOf(rejected));
            assertInstanceOf(HttpProtocolStateException.class, rejected.getCause(), String.valueOf(rejected.getCause()));
            peer.finishTunnel(stream);
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void largeTunnelTransfersResumeAfterBothPeersReturnFlowCredit() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect(null, 200, false);
            byte[] bytes = new byte[100000];

            for (int i = 0; i < bytes.length; i++)
                bytes[i] = (byte) (i * 31);
            ChannelFuture sent = peer.remote.writeAndFlush(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(bytes), true).stream(stream));
            peer.content(stream.id(), bytes, true);
            sent.get(5, TimeUnit.SECONDS);
            ByteBuf retained = ByteBuf.wrap(bytes);
            java.util.concurrent.Future<?> reply = peer.channel.sendData(new DefaultLastHttpContent(retained).streamId(stream.id()));
            peer.nativeContent(stream.id(), bytes, true);
            reply.get(5, TimeUnit.SECONDS);
            assertEquals(0, retained.refCnt());

            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetReleasesWindowBlockedOutputButPreservesApplicationOwnedInput() throws Exception {
        try (Peer peer = new Peer(0)) {
            Http2FrameStream stream = peer.connect(null, 200, false);
            byte[] bytes = new byte[] { 0, -1, 2, 3 };
            peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(bytes), false).stream(stream));
            HttpObject owned = peer.take(stream.id());
            ByteBuf input = null;

            try {
                assertInstanceOf(HttpContent.class, owned);
                assertFalse(owned instanceof LastHttpContent);
                input = ((HttpContent) owned).content();
                assertArrayEquals(bytes, input.asByteArray());
                ByteBuf output = ByteBuf.wrap(new byte[100000]);
                peer.send(new DefaultLastHttpContent(output).streamId(stream.id()));
                peer.barrier();

                assertEquals(1, output.refCnt(), "zero-window output was released before cancellation");
                assertTrue(peer.frames.isEmpty(), "DATA bypassed the zero window");
                peer.write(new DefaultHttp2ResetFrame(Http2ErrorCode.CANCEL).stream(stream));
                peer.aborted(stream.id());
                peer.barrier();

                assertEquals(0, output.refCnt(), "cancelled output retained");
                assertEquals(1, input.refCnt(), "reset stole the application's input");
                assertArrayEquals(bytes, input.asByteArray());
            } finally {
                owned.release();
            }
            assertEquals(0, input.refCnt());
            peer.write(new DefaultHttp2SettingsFrame(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(65535)));
            peer.barrier();
            assertTrue(peer.frames.isEmpty(), "window recovery resurrected cancelled output");

            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void remoteResetAbortsTheTunnelButLeavesTheConnectionUsable() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect(null, 200, false);
            peer.write(new DefaultHttp2ResetFrame(Http2ErrorCode.CANCEL).stream(stream));
            peer.aborted(stream.id());
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedTunnelAndAggregatedSiblingHaveIndependentLifetimes() throws Exception {
        try (Peer peer = new Peer(65535, true)) {
            Http2FrameStream stream = peer.connect(null, 200, false);
            peer.followingRequest();

            assertTrue(peer.partitions.contains(PartitionKey.newKey(stream.id())));
            assertEquals(0, peer.closed.get(stream.id()).get());
            peer.finishTunnel(stream);
            peer.barrier();
            peer.assertRetired(stream.id());
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedResetReleasesBlockedOutputWithoutClosingAggregatedSibling() throws Exception {
        try (Peer peer = new Peer(0, true)) {
            Http2FrameStream stream = peer.connect(null, 200, false);
            byte[] bytes = new byte[] { 0, -1, 2, 3 };
            peer.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(bytes)).stream(stream));
            HttpObject owned = peer.take(stream.id());
            ByteBuf input;
            ByteBuf output = ByteBuf.wrap(new byte[100000]);
            Http2FrameStream sibling;
            try {
                assertInstanceOf(HttpContent.class, owned);
                input = ((HttpContent) owned).content();
                peer.send(new DefaultLastHttpContent(output).streamId(stream.id()));
                peer.barrier();

                assertEquals(1, output.refCnt());
                assertTrue(peer.frames.isEmpty());

                sibling = peer.beginFollowingRequest();
                peer.send(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.EMPTY).streamId(sibling.id()));
                peer.write(new DefaultHttp2ResetFrame(Http2ErrorCode.CANCEL).stream(stream));
                assertEquals(Long.valueOf(stream.id()), peer.resets.poll(5, TimeUnit.SECONDS));
                peer.barrier();

                peer.assertRetired(stream.id());
                assertEquals(0, output.refCnt());
                assertEquals(1, input.refCnt());
                assertArrayEquals(bytes, input.asByteArray());
            } finally {
                owned.release();
            }
            assertEquals(0, input.refCnt());
            peer.finishFollowingRequest(sibling);
            peer.write(new DefaultHttp2SettingsFrame(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(65535)));
            peer.barrier();

            assertTrue(peer.frames.isEmpty());
            peer.assertRetired(stream.id());
            peer.followingRequest();
            peer.healthy();
        }
    }

    private final class Peer implements AutoCloseable {
        final    NetManager                                manager             = new NetManager();
        final    NioEventLoopGroup                         eventLoop           = new NioEventLoopGroup(2);
        final    LinkedBlockingQueue<Throwable>            errors              = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<HttpObject>           received            = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Http2StreamFrame>     frames              = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Long>                 pongs               = new LinkedBlockingQueue<>();
        final    CompletableFuture<Long>                   peerConnectionError = new CompletableFuture<>();
        final    LinkedBlockingQueue<Long>                 resets              = new LinkedBlockingQueue<>();
        final    ConcurrentHashMap<Integer, AtomicInteger> created             = new ConcurrentHashMap<>();
        final    ConcurrentHashMap<Integer, AtomicInteger> closed              = new ConcurrentHashMap<>();
        final    boolean                                   routed;
        volatile ProtoPartitionControl                     partitions;
        long ping;
        volatile NetChannel channel;
        Channel remote;

        private Peer() throws Exception {
            this(65535);
        }

        private Peer(int receiveWindow) throws Exception {
            this(receiveWindow, false);
        }

        private Peer(int receiveWindow, boolean routed) throws Exception {
            this.routed = routed;
            InteropTls tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
            try {
                NetListen listener = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> {
                    channel = (NetChannel) stack.getChannel();
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    if (tls != null) {
                        SslConfig ssl = tls.netaConfig(true, "h2");
                        ssl.setProtocols(new String[] { transport });
                        stack.addLast("ssl", limits, new SslDuplex(ssl));
                    }

                    stack.addLast("frames", limits, new Http2FrameDuplex(true));
                    stack.addLast("objects", limits, new Http2ObjectDuplex(true));
                    ProtoInitializer capture = branch -> branch.addLastDecoder("capture", limits, new ProtoHandler<HttpObject, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                            if (tls != null && src.hasMore()) {
                                assertEquals(transport, context.context(SslContext.class).getProtocol());
                                assertEquals("h2", context.context(SslContext.class).getApplicationProtocol());
                            }
                            while (src.hasMore())
                                received.add(src.takeMessage());

                            return ProtoStatus.Next;
                        }

                        @Override
                        public ProtoStatus onError(ProtoContext context, Throwable failure, ProtoExceptionHolder holder) {
                            errors.add(failure);
                            return ProtoStatus.Next;
                        }

                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event) {
                            if (event.getData() instanceof AbstractHttp2Event) {
                                if (event.getData() instanceof Http2GoawayEvent goaway && goaway.isRemote() && goaway.errorCode() != Http2ErrorCode.NO_ERROR) {
                                    peerConnectionError.complete(goaway.errorCode());
                                }
                                if (routed && event.getData() instanceof Http2ResetEvent reset) {
                                    assertTrue(reset.isRemote());
                                    assertEquals(Http2ErrorCode.CANCEL, reset.errorCode());
                                    resets.add(reset.streamId());
                                }
                                ((AbstractHttp2Event) event.getData()).release();
                                return false;
                            }
                            return true;
                        }
                    });
                    if (routed) {
                        stack.nextPartition("streams", limits, new Http2ObjectPartitionSelector(), parts -> {
                            partitions = parts.control();
                            Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                            parts.policy(policy).byDefault(ctx -> ctx.addLast("lifecycle", new Http2ObjectStreamManager(partitions, policy))).byInitializer(ctx -> {
                                ctx.addLastDecoder("partition-lifetime", limits, new ProtoHandler<HttpObject, HttpObject>() {
                                    private int stream;

                                    @Override
                                    public void onInit(String name, int size, ProtoContext context) {
                                        this.stream = Integer.parseInt(PartitionKey.findKey(context).getKey());
                                        created.computeIfAbsent(this.stream, ignored -> new AtomicInteger()).incrementAndGet();
                                        closed.computeIfAbsent(this.stream, ignored -> new AtomicInteger());
                                    }

                                    @Override
                                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                                        while (src.hasMore() && dst.hasSlot())
                                            assertTrue(dst.offerMessage(src.takeMessage()));
                                        return ProtoStatus.Next;
                                    }

                                    @Override
                                    public void onClose(ProtoContext context) {
                                        closed.get(this.stream).incrementAndGet();
                                    }
                                });
                                ctx.<HttpObject, HttpObject>nextRouteAsStatic("request-kind", limits, (context, src, dst) -> {
                                    if (!src.hasMore()) {
                                        return null;
                                    }

                                    HttpObject first = src.peekMessage();
                                    assertInstanceOf(HttpRequest.class, first);
                                    return HttpMethod.CONNECT.equals(((HttpRequest) first).method()) ? "tunnel" : "message";
                                }, routes -> {
                                    routes.branchByInitializer("tunnel", capture);
                                    routes.branchByInitializer("message", leaf -> {
                                        leaf.addLastDecoder("aggregate", limits, new HttpRequestAggregator(262144));
                                        capture.config(leaf);
                                    });
                                });
                            });
                        });
                    } else {
                        capture.config(stack);
                    }
                }, TcpProvider.newConfig());
                this.remote = new Bootstrap().group(this.eventLoop).channel(NioSocketChannel.class).handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel socket) {
                        if (tls != null) {
                            SSLEngine engine = tls.clientContext.createSSLEngine("localhost", listener.getListenPort());
                            engine.setUseClientMode(true);
                            SSLParameters parameters = engine.getSSLParameters();
                            parameters.setProtocols(new String[] { transport });
                            parameters.setApplicationProtocols(new String[] { "h2" });
                            parameters.setEndpointIdentificationAlgorithm("HTTPS");
                            engine.setSSLParameters(parameters);
                            socket.pipeline().addLast(new SslHandler(engine));
                        }
                        socket.pipeline().addLast(Http2FrameCodecBuilder.forClient().initialSettings(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(receiveWindow)).build());
                        socket.pipeline().addLast(new Http2ChannelDuplexHandler() {
                            @Override
                            public void channelRead(ChannelHandlerContext context, Object message) {
                                if (message instanceof Http2HeadersFrame || message instanceof Http2DataFrame || message instanceof Http2ResetFrame || message instanceof Http2PushPromiseFrame) {
                                    frames.add((Http2StreamFrame) message);
                                } else {
                                    if (message instanceof Http2PingFrame && ((Http2PingFrame) message).ack()) {
                                        pongs.add(((Http2PingFrame) message).content());
                                    }
                                    if (message instanceof Http2GoAwayFrame) {
                                        errors.add(new AssertionError("unexpected GOAWAY: " + message));
                                    }
                                    ReferenceCountUtil.release(message);
                                }
                            }

                            @Override
                            public void exceptionCaught(ChannelHandlerContext context, Throwable failure) {
                                errors.add(failure);
                            }
                        });
                    }
                }).connect("localhost", listener.getListenPort()).sync().channel();
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private Http2FrameStream request(String length) throws Exception {
            return request(length, "target.example:443");
        }

        private Http2FrameStream request(String length, String authority) throws Exception {
            Http2FrameStream stream = this.remote.pipeline().get(Http2ChannelDuplexHandler.class).newStream();
            io.netty.handler.codec.http2.Http2Headers fields = new DefaultHttp2Headers().method("CONNECT").authority(authority);
            if (length != null) {
                fields.add("content-length", length);
            }
            write(new DefaultHttp2HeadersFrame(fields, false).stream(stream));
            initial(stream.id(), "CONNECT", authority, null);
            return stream;
        }

        private Http2FrameStream connect(String length, int status, boolean staged) throws Exception {
            Http2FrameStream stream = request(length);
            acceptTunnel(stream, status, staged);
            return stream;
        }

        private void acceptTunnel(Http2FrameStream stream, int status, boolean staged) throws Exception {
            if (staged) {
                send(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status)).streamId(stream.id()));
                send(new DefaultLastHttpHeaders().streamId(stream.id()));
            } else {
                send(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status), ByteBuf.EMPTY).streamId(stream.id()));
            }
            Http2HeadersFrame response = frame(Http2HeadersFrame.class, stream.id());
            assertEquals(Integer.toString(status), response.headers().status().toString());
            assertNull(response.headers().get("content-length"));
            assertFalse(response.isEndStream());
        }

        private void finishTunnel(Http2FrameStream stream) throws Exception {
            byte[] input = new byte[] { 0, -1, 13, 10, 72, 84, 84, 80 };
            write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(input), true).stream(stream));
            content(stream.id(), input, true);
            byte[] output = new byte[] { 1, 0, -1 };
            ByteBuf retained = ByteBuf.wrap(output);
            send(new DefaultLastHttpContent(retained).streamId(stream.id()));
            nativeContent(stream.id(), output, true);
            assertEquals(0, retained.refCnt());
        }

        private void followingRequest() throws Exception {
            Http2FrameStream stream = beginFollowingRequest();
            send(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.EMPTY).streamId(stream.id()));
            finishFollowingRequest(stream);
        }

        private Http2FrameStream beginFollowingRequest() throws Exception {
            Http2FrameStream stream = this.remote.pipeline().get(Http2ChannelDuplexHandler.class).newStream();
            io.netty.handler.codec.http2.Http2Headers fields = new DefaultHttp2Headers().method("GET").scheme(StringUtils.equals(transport, "TCP") ? "http" : "https").authority("localhost").path("/following");
            fields.add("x-connect-dictionary", "rejected-trailer");
            write(new DefaultHttp2HeadersFrame(fields, true).stream(stream));
            if (this.routed) {
                HttpObject message = take(stream.id());
                try {
                    assertInstanceOf(FullHttpRequest.class, message);
                    FullHttpRequest request = (FullHttpRequest) message;
                    assertFalse(request.isBad());
                    assertEquals(HttpMethod.GET, request.method());
                    assertEquals("/following", request.uri());
                    assertEquals("rejected-trailer", request.getString("x-connect-dictionary"));
                    assertEquals(0, request.content().readableBytes());
                } finally {
                    message.release();
                }
            } else {
                initial(stream.id(), "GET", "/following", "rejected-trailer");
                content(stream.id(), new byte[0], true);
            }
            return stream;
        }

        private void finishFollowingRequest(Http2FrameStream stream) throws Exception {
            Http2HeadersFrame response = frame(Http2HeadersFrame.class, stream.id());
            assertEquals("200", response.headers().status().toString());
            if (!response.isEndStream()) {
                nativeContent(stream.id(), new byte[0], true);
            }
            if (this.routed) {
                barrier();
                assertRetired(stream.id());
            }
        }

        private void assertRetired(int id) {
            assertFalse(this.partitions.contains(PartitionKey.newKey(id)));
            assertEquals(1, this.created.get(id).get());
            assertEquals(1, this.closed.get(id).get());
        }

        private void initial(int id, String method, String uri, String dictionary) throws Exception {
            HttpObject line = take(id);
            try {
                assertInstanceOf(HttpRequest.class, line, line.toString());
                assertFalse(line.isBad());
                assertEquals(method, ((HttpRequest) line).method().name());
                assertEquals(uri, ((HttpRequest) line).uri());
            } finally {
                line.release();
            }
            HttpObject headers = take(id);
            try {
                assertInstanceOf(LastHttpHeaders.class, headers, headers.toString());
                assertEquals(dictionary, ((HttpHeaders) headers).getString("x-connect-dictionary"));
            } finally {
                headers.release();
            }
        }

        private void content(int id, byte[] expected, boolean last) throws Exception {
            int offset = 0;
            boolean ended;
            do {
                HttpObject message = take(id);
                try {
                    assertInstanceOf(HttpContent.class, message, message.toString());
                    assertFalse(message.isBad());
                    byte[] bytes = ((HttpContent) message).content().asByteArray();
                    assertTrue(offset + bytes.length <= expected.length, "excess tunnel bytes");
                    for (byte value : bytes)
                        assertEquals(expected[offset++], value, "byte " + offset);
                    ended = message instanceof LastHttpContent;
                } finally {
                    message.release();
                }
            } while (offset < expected.length || (last && !ended));

            assertEquals(expected.length, offset);
            assertEquals(last, ended);
        }

        private void aborted(int id) throws Exception {
            HttpObject message = take(id);
            try {
                assertInstanceOf(LastHttpContent.class, message);
                assertTrue(message.isBad());
            } finally {
                message.release();
            }
        }

        private void nativeContent(int id, byte[] expected, boolean last) throws Exception {
            int offset = 0;
            boolean ended;
            do {
                Http2DataFrame data = frame(Http2DataFrame.class, id);
                int credit = data.initialFlowControlledBytes();
                Http2FrameStream stream = data.stream();

                try {
                    assertTrue(offset + data.content().readableBytes() <= expected.length, "excess peer bytes");
                    while (data.content().isReadable())
                        assertEquals(expected[offset++], data.content().readByte(), "byte " + offset);
                    ended = data.isEndStream();
                } finally {
                    data.release();
                }
                if (credit > 0) {
                    write(new DefaultHttp2WindowUpdateFrame(credit).stream(stream));
                }
            } while (offset < expected.length || (last && !ended));

            assertEquals(expected.length, offset);
            assertEquals(last, ended);
        }

        private HttpObject take(int id) throws Exception {
            HttpObject message = this.received.poll(5, TimeUnit.SECONDS);
            assertNotNull(message, this.errors.toString());
            if (message.streamId() != id) {
                long actual = message.streamId();
                message.release();
                fail("expected stream " + id + ", got " + actual);
            }
            return message;
        }

        private <T extends Http2StreamFrame> T frame(Class<T> type, int id) throws Exception {
            Http2StreamFrame frame = this.frames.poll(5, TimeUnit.SECONDS);
            assertNotNull(frame, this.errors.toString());
            try {
                assertTrue(type.isInstance(frame), frame.toString());
                assertEquals(id, frame.stream().id());
                if (!StringUtils.equals(transport, "TCP")) {
                    SSLEngine engine = this.remote.pipeline().get(SslHandler.class).engine();
                    assertEquals(transport, engine.getSession().getProtocol());
                    assertEquals("h2", engine.getApplicationProtocol());
                }
                return type.cast(frame);
            } catch (AssertionError failure) {
                ReferenceCountUtil.release(frame);
                throw failure;
            }
        }

        private void write(Object frame) throws Exception {
            this.remote.writeAndFlush(frame).get(5, TimeUnit.SECONDS);
        }

        private void send(HttpObject message) throws Exception {
            this.channel.sendData(message).get(5, TimeUnit.SECONDS);
        }

        private void barrier() throws Exception {
            long token = ++this.ping;
            write(new DefaultHttp2PingFrame(token));
            assertEquals(Long.valueOf(token), this.pongs.poll(5, TimeUnit.SECONDS), this.errors.toString());
        }

        private void healthy() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertTrue(this.received.isEmpty(), this.received.toString());
            assertTrue(this.frames.isEmpty(), this.frames.toString());
            assertTrue(this.resets.isEmpty(), this.resets.toString());
            assertFalse(this.channel.isClose());
        }

        @Override
        public void close() throws Exception {
            try {
                this.manager.shutdown();
            } finally {
                try {
                    if (this.remote != null) {
                        this.remote.close().sync();
                    }
                    this.eventLoop.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
                } finally {
                    HttpObject message;
                    while ((message = this.received.poll()) != null)
                        message.release();
                    Http2StreamFrame frame;
                    while ((frame = this.frames.poll()) != null)
                        ReferenceCountUtil.release(frame);
                }
            }
        }
    }
}
