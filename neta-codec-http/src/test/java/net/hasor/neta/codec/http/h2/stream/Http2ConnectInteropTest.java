/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.stream;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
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
public class Http2ConnectInteropTest {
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

    public Http2ConnectInteropTest(String transport, boolean oneSlot) {
        this.transport = transport;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tunnelDataAndHalfCloseDoNotEndTheConnection() throws Exception {
        tunnel(null);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void successfulConnectIgnoresContentLengthForTunnelData() throws Exception {
        for (String length : new String[] { "0", "invalid", "1,2", "9223372036854775808" })
            tunnel(length);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void allSuccessfulStatusesEstablishATunnel() throws Exception {
        for (int status : new int[] { 204, 205 })
            tunnel(null, status);
    }

    private void tunnel(String contentLength) throws Exception {
        tunnel(contentLength, 200);
    }

    private void tunnel(String contentLength, int status) throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect(contentLength, status);
            byte[] incoming = new byte[] { 0, -1, 13, 10, 72, 84, 84, 80 };
            peer.data(stream, incoming, true);
            peer.content(1, incoming, true);
            byte[] outgoing = new byte[] { 1, 2, 0, -1 };
            ByteBuf retained = ByteBuf.wrap(outgoing);
            peer.send(new DefaultLastHttpContent(retained).streamId(1));

            assertArrayEquals(outgoing, peer.peerData.poll(5, TimeUnit.SECONDS));
            assertTrue(peer.peerEnd.get(5, TimeUnit.SECONDS));
            assertEquals(0, retained.refCnt());

            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectedStreamRejectsTrailersAndKeepsTheCompressionDictionary() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect(null);
            io.netty.handler.codec.http2.Http2Headers fields = new DefaultHttp2Headers();
            fields.add("x-connect-dictionary", "value-from-rejected-trailers");
            peer.headers(stream, fields, true);
            peer.reset(1, Http2ErrorCode.PROTOCOL_ERROR);
            HttpObject aborted = peer.take(1);
            try {
                assertInstanceOf(LastHttpContent.class, aborted);
                assertTrue(aborted.isBad(), "rejected tunnel must terminate as bad content");
            } finally {
                aborted.release();
            }
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedConnectRetainsOrdinaryResponseFraming() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect("4", 403);
            byte[] body = new byte[] { 'n', 'o', 'p', 'e' };
            peer.data(stream, body, true);
            peer.content(1, body, true);
            peer.send(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));

            assertArrayEquals(new byte[0], peer.peerData.poll(5, TimeUnit.SECONDS));
            assertTrue(peer.peerEnd.get(5, TimeUnit.SECONDS));

            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectedStreamRejectsPushAndKeepsTheCompressionDictionary() throws Exception {
        try (Peer peer = new Peer()) {
            Http2FrameStream stream = peer.connect(null);
            io.netty.handler.codec.http2.Http2Headers fields = new DefaultHttp2Headers().method("GET").scheme("https").authority("localhost").path("/pushed");
            fields.add("x-connect-dictionary", "value-from-rejected-trailers");
            Http2FrameStream promised = peer.remote.pipeline().get(Http2ChannelDuplexHandler.class).newStream();
            peer.remote.writeAndFlush(new DefaultHttp2PushPromiseFrame(fields).stream(stream).pushStream(promised)).get(5, TimeUnit.SECONDS);
            assertEquals(2, promised.id());
            peer.reset(2, Http2ErrorCode.CANCEL);
            peer.reset(1, Http2ErrorCode.PROTOCOL_ERROR);
            HttpObject aborted = peer.take(1);
            try {
                assertInstanceOf(LastHttpContent.class, aborted);
                assertTrue(aborted.isBad());
            } finally {
                aborted.release();
            }
            peer.followingRequest();
            assertEquals(0, peer.pushCount, "push reached application");

            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetReleasesWindowBlockedOutputButPreservesApplicationOwnedInput() throws Exception {
        try (Peer peer = new Peer(0)) {
            Http2FrameStream stream = peer.connect(null);
            byte[] bytes = new byte[] { 0, -1, 2, 3 };
            peer.data(stream, bytes, false);
            HttpObject owned = peer.take(1);
            ByteBuf input = null;

            try {
                assertInstanceOf(HttpContent.class, owned);
                assertFalse(owned instanceof LastHttpContent);
                input = ((HttpContent) owned).content();
                assertArrayEquals(bytes, input.asByteArray());
                ByteBuf output = ByteBuf.wrap(new byte[100000]);
                peer.send(new DefaultLastHttpContent(output).streamId(1));
                peer.barrier();

                assertEquals(1, output.refCnt(), "zero-window output was released before cancellation");
                assertTrue(peer.peerData.isEmpty(), "DATA bypassed the zero window");
                peer.remote.writeAndFlush(new DefaultHttp2ResetFrame(Http2ErrorCode.CANCEL).stream(stream)).get(5, TimeUnit.SECONDS);
                HttpObject aborted = peer.take(1);
                try {
                    assertInstanceOf(LastHttpContent.class, aborted);
                    assertTrue(aborted.isBad());
                } finally {
                    aborted.release();
                }
                peer.barrier();

                assertEquals(0, output.refCnt(), "cancelled output retained");
                assertEquals(1, input.refCnt(), "reset stole the application's input");
                assertArrayEquals(bytes, input.asByteArray());
            } finally {
                owned.release();
            }
            assertEquals(0, input.refCnt());
            peer.remote.writeAndFlush(new DefaultHttp2SettingsFrame(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(65535))).get(5, TimeUnit.SECONDS);
            peer.barrier();
            assertTrue(peer.peerData.isEmpty(), "window recovery resurrected cancelled output");

            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedTunnelAndAggregatedSiblingHaveIndependentLifetimes() throws Exception {
        try (Peer peer = new Peer(65535, true)) {
            Http2FrameStream tunnel = peer.connect(null);
            peer.followingRequest();

            assertTrue(peer.partitions.contains(PartitionKey.newKey(tunnel.id())));
            assertEquals(0, peer.closed.get(tunnel.id()).get());
            byte[] incoming = new byte[] { 0, -1, 2 };
            peer.data(tunnel, incoming, true);
            peer.content(tunnel.id(), incoming, true);
            peer.barrier();
            assertTrue(peer.partitions.contains(PartitionKey.newKey(tunnel.id())), "remote FIN closed the writable tunnel");
            ByteBuf outgoing = ByteBuf.wrap(new byte[] { 3, 0, -1 });
            peer.send(new DefaultLastHttpContent(outgoing).streamId(tunnel.id()));

            assertArrayEquals(new byte[] { 3, 0, -1 }, peer.peerData.poll(5, TimeUnit.SECONDS));
            assertTrue(peer.peerEnd.get(5, TimeUnit.SECONDS));
            peer.barrier();

            peer.assertRetired(tunnel.id());
            assertEquals(0, outgoing.refCnt());
            peer.assertInputReleased(tunnel.id());
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedClientHalfCloseLeavesTheInboundTunnelOpen() throws Exception {
        try (Peer peer = new Peer(65535, true)) {
            Http2FrameStream tunnel = peer.connect(null);
            ByteBuf outgoing = ByteBuf.wrap(new byte[] { 1, 0, -1 });
            peer.send(new DefaultLastHttpContent(outgoing).streamId(tunnel.id()));

            assertArrayEquals(new byte[] { 1, 0, -1 }, peer.peerData.poll(5, TimeUnit.SECONDS));
            assertTrue(peer.peerEnd.get(5, TimeUnit.SECONDS));
            peer.barrier();

            assertEquals(0, outgoing.refCnt());
            assertTrue(peer.partitions.contains(PartitionKey.newKey(tunnel.id())), "local FIN closed the readable tunnel");
            assertEquals(0, peer.closed.get(tunnel.id()).get());

            peer.followingRequest();
            byte[] incoming = new byte[] { 'H', 'T', 'T', 'P', '/', '1', '.', '1', 0, -1 };
            peer.data(tunnel, incoming, true);
            peer.content(tunnel.id(), incoming, true);
            peer.barrier();

            peer.assertRetired(tunnel.id());
            peer.assertInputReleased(tunnel.id());
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedRejectedConnectFinishesAsAnOrdinaryResponse() throws Exception {
        try (Peer peer = new Peer(65535, true)) {
            Http2FrameStream stream = peer.connect("4", 403);
            byte[] body = new byte[] { 'n', 'o', 'p', 'e' };
            peer.data(stream, body, true);
            peer.content(stream.id(), body, true);
            peer.send(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(stream.id()));

            assertArrayEquals(new byte[0], peer.peerData.poll(5, TimeUnit.SECONDS));
            assertTrue(peer.peerEnd.get(5, TimeUnit.SECONDS));
            peer.barrier();

            peer.assertRetired(stream.id());
            peer.assertInputReleased(stream.id());
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void routedResetReleasesBlockedOutputWithoutAbortingAnAggregatingSibling() throws Exception {
        try (Peer peer = new Peer(0, true)) {
            Http2FrameStream tunnel = peer.connect(null);
            Http2FrameStream sibling = peer.beginFollowingRequest();
            peer.headers(sibling, new DefaultHttp2Headers().status("200").add("content-length", "6"), false);
            peer.data(sibling, new byte[] { 'a', 'b', 'c' }, false);
            peer.barrier();
            assertTrue(peer.received.isEmpty(), "partial response escaped aggregation");
            byte[] bytes = new byte[] { 0, -1, 2, 3 };
            peer.data(tunnel, bytes, false);
            HttpObject owned = peer.take(tunnel.id());
            ByteBuf input;
            ByteBuf output = ByteBuf.wrap(new byte[100000]);

            try {
                assertInstanceOf(HttpContent.class, owned);
                input = ((HttpContent) owned).content();
                peer.send(new DefaultLastHttpContent(output).streamId(tunnel.id()));
                peer.barrier();

                assertEquals(1, output.refCnt());
                assertTrue(peer.peerData.isEmpty());
                peer.remote.writeAndFlush(new DefaultHttp2ResetFrame(Http2ErrorCode.CANCEL).stream(tunnel)).get(5, TimeUnit.SECONDS);
                assertEquals(Long.valueOf(tunnel.id()), peer.resets.poll(5, TimeUnit.SECONDS));
                peer.barrier();

                peer.assertRetired(tunnel.id());
                assertEquals(0, output.refCnt());
                assertEquals(1, input.refCnt());
                assertArrayEquals(bytes, input.asByteArray());
                assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling.id())));
                peer.data(sibling, new byte[] { 'd', 'e', 'f' }, true);
                peer.fullResponse(sibling.id(), new byte[] { 'a', 'b', 'c', 'd', 'e', 'f' }, null);
            } finally {
                owned.release();
            }
            assertEquals(0, input.refCnt());
            peer.remote.writeAndFlush(new DefaultHttp2SettingsFrame(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(65535))).get(5, TimeUnit.SECONDS);
            peer.barrier();

            assertTrue(peer.peerData.isEmpty(), "window recovery resurrected cancelled output");
            peer.assertRetired(tunnel.id());
            peer.assertRetired(sibling.id());
            peer.assertInputReleased(tunnel.id());
            peer.assertInputReleased(sibling.id());
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resettingAnIncompleteAggregateDoesNotCloseTheRoutedTunnel() throws Exception {
        try (Peer peer = new Peer(65535, true)) {
            Http2FrameStream tunnel = peer.connect(null);
            Http2FrameStream sibling = peer.beginFollowingRequest();
            peer.headers(sibling, new DefaultHttp2Headers().status("200").add("content-length", "6"), false);
            peer.data(sibling, new byte[] { 'a', 'b', 'c' }, false);
            peer.barrier();
            assertTrue(peer.received.isEmpty());
            peer.remote.writeAndFlush(new DefaultHttp2ResetFrame(Http2ErrorCode.CANCEL).stream(sibling)).get(5, TimeUnit.SECONDS);
            assertEquals(Long.valueOf(sibling.id()), peer.resets.poll(5, TimeUnit.SECONDS));
            peer.barrier();

            peer.assertRetired(sibling.id());
            peer.assertInputReleased(sibling.id());
            assertTrue(peer.received.isEmpty(), "canceled aggregate was published");
            assertTrue(peer.partitions.contains(PartitionKey.newKey(tunnel.id())));
            byte[] bytes = new byte[] { -1, 0, 3 };
            peer.data(tunnel, bytes, true);
            peer.content(tunnel.id(), bytes, true);
            peer.send(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(tunnel.id()));

            assertTrue(peer.peerEnd.get(5, TimeUnit.SECONDS));
            assertArrayEquals(new byte[0], peer.peerData.poll(5, TimeUnit.SECONDS));
            peer.barrier();

            peer.assertRetired(tunnel.id());
            peer.assertInputReleased(tunnel.id());
            peer.followingRequest();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedAggregateRemainsApplicationOwnedAfterConnectionClose() throws Exception {
        HttpObject owned = null;
        ByteBuf body = null;
        byte[] expected = new byte[] { 'a', 0, -1, 'b' };

        try {
            try (Peer peer = new Peer(65535, true)) {
                peer.connect(null);
                Http2FrameStream sibling = peer.beginFollowingRequest();
                peer.headers(sibling, new DefaultHttp2Headers().status("200").add("content-length", "4"), false);
                peer.data(sibling, expected, true);
                owned = peer.take(sibling.id());
                assertInstanceOf(FullHttpResponse.class, owned);
                body = ((FullHttpResponse) owned).content();
                assertArrayEquals(expected, body.asByteArray());
                peer.barrier();
                peer.healthy();
            }
            assertArrayEquals(expected, body.asByteArray(), "connection cleanup stole the application's response");
            assertEquals(1, body.refCnt());
        } finally {
            if (owned != null) {
                owned.release();
            }
        }
        assertEquals(0, body.refCnt());
    }

    private final class Peer implements AutoCloseable {
        final    NetManager                                 manager      = new NetManager();
        final    NioEventLoopGroup                          eventLoop    = new NioEventLoopGroup(2);
        final    Queue<Throwable>                           errors       = new ConcurrentLinkedQueue<>();
        final    LinkedBlockingQueue<HttpObject>            received     = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Http2FrameStream>      requests     = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<byte[]>                peerData     = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Http2ResetFrame>       peerResets   = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Long>                  pongs        = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Long>                  resets       = new LinkedBlockingQueue<>();
        final    ConcurrentHashMap<Integer, HttpMethod>     methods      = new ConcurrentHashMap<>();
        final    ConcurrentHashMap<Integer, AtomicInteger>  created      = new ConcurrentHashMap<>();
        final    ConcurrentHashMap<Integer, AtomicInteger>  closed       = new ConcurrentHashMap<>();
        final    ConcurrentHashMap<Integer, Queue<ByteBuf>> inputBuffers = new ConcurrentHashMap<>();
        final    boolean                                    routed;
        volatile ProtoPartitionControl                      partitions;
        int  nextRequestId = 3;
        long ping;
        final CompletableFuture<Boolean> peerEnd = new CompletableFuture<>();
        NetChannel channel;
        Channel    listener;
        Channel    remote;
        volatile int pushCount;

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
                this.listener = new ServerBootstrap().group(this.eventLoop).channel(NioServerSocketChannel.class).childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel socket) {
                        remote = socket;
                        if (tls != null) {
                            SSLEngine engine = tls.serverContext.createSSLEngine();
                            engine.setUseClientMode(false);
                            SSLParameters parameters = engine.getSSLParameters();
                            parameters.setProtocols(new String[] { transport });
                            parameters.setApplicationProtocols(new String[] { "h2" });
                            engine.setSSLParameters(parameters);
                            socket.pipeline().addLast(new SslHandler(engine));
                        }
                        socket.pipeline().addLast(Http2FrameCodecBuilder.forServer().initialSettings(new io.netty.handler.codec.http2.Http2Settings().initialWindowSize(receiveWindow)).build());
                        socket.pipeline().addLast(new Http2ChannelDuplexHandler() {
                            @Override
                            public void channelRead(ChannelHandlerContext context, Object message) {
                                try {
                                    if (message instanceof Http2HeadersFrame frame) {
                                        assertEquals(frame.stream().id() == 1 ? "CONNECT" : "GET", frame.headers().method().toString());
                                        assertEquals(frame.stream().id() != 1, frame.isEndStream());
                                        if (frame.stream().id() == 1) {
                                            assertNull(frame.headers().scheme());
                                            assertNull(frame.headers().path());
                                            assertEquals("target.example:443", frame.headers().authority().toString());
                                        }
                                        requests.add(frame.stream());
                                    } else if (message instanceof Http2DataFrame frame) {
                                        byte[] bytes = new byte[frame.content().readableBytes()];
                                        frame.content().readBytes(bytes);
                                        peerData.add(bytes);
                                        if (frame.isEndStream()) {
                                            peerEnd.complete(true);
                                        }
                                    } else if (message instanceof Http2ResetFrame) {
                                        peerResets.add((Http2ResetFrame) message);
                                    } else if (message instanceof Http2PingFrame && ((Http2PingFrame) message).ack()) {
                                        pongs.add(((Http2PingFrame) message).content());
                                    }
                                } catch (Throwable failure) {
                                    errors.add(failure);
                                } finally {
                                    ReferenceCountUtil.release(message);
                                }
                            }

                            @Override
                            public void exceptionCaught(ChannelHandlerContext context, Throwable failure) {
                                errors.add(failure);
                            }
                        });
                    }
                }).bind("127.0.0.1", 0).sync().channel();
                int port = ((InetSocketAddress) this.listener.localAddress()).getPort();
                this.channel = this.manager.connectSync(new InetSocketAddress("localhost", port), ctx -> {
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    if (tls != null) {
                        SslConfig ssl = tls.netaConfig(false, "h2");
                        ssl.setProtocols(new String[] { transport });
                        ssl.setPeerHost("localhost");
                        ssl.setEndpointAlgorithm("HTTPS");
                        ctx.addLast("ssl", limits, new SslDuplex(ssl));
                    }

                    ctx.addLast("frames", limits, new Http2FrameDuplex(false));
                    ctx.addLast("objects", limits, new Http2ObjectDuplex(false));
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
                            if (event.getData() instanceof Http2PushPromiseEvent) {
                                pushCount++;
                            }
                            if (event.getData() instanceof AbstractHttp2Event) {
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
                        ctx.nextPartition("streams", limits, new Http2ObjectPartitionSelector(), parts -> {
                            partitions = parts.control();
                            Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                            parts.policy(policy).byDefault(control -> control.addLast("lifecycle", new Http2ObjectStreamManager(partitions, policy))).byInitializer(partition -> {
                                partition.addLastDecoder("partition-lifetime", limits, new ProtoHandler<HttpObject, HttpObject>() {
                                    private int stream;

                                    @Override
                                    public void onInit(String name, int size, ProtoContext context) {
                                        this.stream = Integer.parseInt(PartitionKey.findKey(context).getKey());
                                        created.computeIfAbsent(this.stream, ignored -> new AtomicInteger()).incrementAndGet();
                                        closed.computeIfAbsent(this.stream, ignored -> new AtomicInteger());
                                    }

                                    @Override
                                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                                        while (src.hasMore() && dst.hasSlot()) {
                                            HttpObject message = src.takeMessage();
                                            if (message instanceof HttpContent) {
                                                ByteBuf body = ((HttpContent) message).content();
                                                if (body.readableBytes() > 0) {
                                                    inputBuffers.computeIfAbsent(this.stream, ignored -> new ConcurrentLinkedQueue<>()).add(body);
                                                }
                                            }
                                            assertTrue(dst.offerMessage(message));
                                        }
                                        return ProtoStatus.Next;
                                    }

                                    @Override
                                    public void onClose(ProtoContext context) {
                                        closed.get(this.stream).incrementAndGet();
                                    }
                                });
                                partition.<HttpObject, HttpObject>nextRouteAsStatic("response-kind", limits, (context, src, dst) -> {
                                    int id = Integer.parseInt(PartitionKey.findKey(context).getKey());
                                    HttpMethod method = methods.get(id);
                                    assertNotNull(method, "missing caller request metadata");
                                    return HttpMethod.CONNECT.equals(method) ? "tunnel" : "message";
                                }, routes -> {
                                    routes.branchByInitializer("tunnel", capture);
                                    routes.branchByInitializer("message", leaf -> {
                                        leaf.addLastDecoder("aggregate", limits, new HttpResponseAggregator(262144));
                                        capture.config(leaf);
                                    });
                                });
                            });
                        });
                    } else {
                        capture.config(ctx);
                    }
                }, TcpProvider.newConfig());
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private Http2FrameStream connect(String contentLength) throws Exception {
            return connect(contentLength, 200);
        }

        private Http2FrameStream connect(String contentLength, int status) throws Exception {
            send(new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.CONNECT, "target.example:443", ByteBuf.EMPTY).streamId(1));
            Http2FrameStream stream = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(stream, this.errors.toString());
            io.netty.handler.codec.http2.Http2Headers fields = new DefaultHttp2Headers().status(Integer.toString(status));
            if (contentLength != null) {
                fields.add("content-length", contentLength);
            }
            headers(stream, fields, false);
            initial(1, null, status);
            return stream;
        }

        private void followingRequest() throws Exception {
            Http2FrameStream stream = beginFollowingRequest();
            io.netty.handler.codec.http2.Http2Headers fields = new DefaultHttp2Headers().status("200");
            fields.add("x-connect-dictionary", "value-from-rejected-trailers");
            headers(stream, fields, true);
            if (this.routed) {
                fullResponse(stream.id(), new byte[0], "value-from-rejected-trailers");
                barrier();
                assertRetired(stream.id());
            } else {
                initial(stream.id(), "value-from-rejected-trailers");
                content(stream.id(), new byte[0], true);
            }
        }

        private Http2FrameStream beginFollowingRequest() throws Exception {
            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/following", ByteBuf.EMPTY);
            request.scheme(StringUtils.equals(transport, "TCP") ? "http" : "https");
            request.addHeader("host", "localhost");
            int id = this.nextRequestId;
            this.nextRequestId += 2;
            send(request.streamId(id));
            Http2FrameStream stream = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(stream, this.errors.toString());
            assertEquals(id, stream.id());
            return stream;
        }

        private void fullResponse(int id, byte[] body, String dictionary) throws Exception {
            HttpObject object = take(id);
            try {
                assertInstanceOf(FullHttpResponse.class, object, object.getClass().getName());
                FullHttpResponse response = (FullHttpResponse) object;
                assertFalse(response.isBad());
                assertEquals(200, response.status().code());
                assertArrayEquals(body, response.content().asByteArray());
                assertEquals(dictionary, response.getString("x-connect-dictionary"));
            } finally {
                object.release();
            }
        }

        private void assertRetired(int id) {
            assertFalse(this.partitions.contains(PartitionKey.newKey(id)));
            assertEquals(1, this.created.get(id).get());
            assertEquals(1, this.closed.get(id).get());
        }

        private void assertInputReleased(int id) {
            Queue<ByteBuf> buffers = this.inputBuffers.get(id);
            assertNotNull(buffers, "no input buffer observed for stream " + id);
            assertFalse(buffers.isEmpty());
            for (ByteBuf buffer : buffers)
                assertEquals(0, buffer.refCnt(), "retained input for stream " + id);
        }

        private void initial(int stream, String dictionaryValue) throws Exception {
            initial(stream, dictionaryValue, 200);
        }

        private void initial(int stream, String dictionaryValue, int status) throws Exception {
            HttpObject line = take(stream);
            try {
                assertInstanceOf(HttpResponse.class, line, line.getClass().getName());
                assertEquals(status, ((HttpResponse) line).status().code());
            } finally {
                line.release();
            }
            HttpObject fields = take(stream);
            try {
                assertInstanceOf(LastHttpHeaders.class, fields, fields.getClass().getName());
                assertEquals(dictionaryValue, ((HttpHeaders) fields).getString("x-connect-dictionary"));
            } finally {
                fields.release();
            }
        }

        private void content(int stream, byte[] expected, boolean last) throws Exception {
            HttpObject object = take(stream);
            try {
                assertInstanceOf(HttpContent.class, object, object.getClass().getName());
                assertEquals(last, object instanceof LastHttpContent);
                assertArrayEquals(expected, ((HttpContent) object).content().asByteArray());
            } finally {
                object.release();
            }
        }

        private HttpObject take(int stream) throws Exception {
            HttpObject object = this.received.poll(5, TimeUnit.SECONDS);
            assertNotNull(object, this.errors + ", resets=" + this.peerResets);
            assertEquals(stream, object.streamId());
            return object;
        }

        private void send(HttpObject message) throws Exception {
            if (message instanceof HttpRequest) {
                this.methods.put(Math.toIntExact(message.streamId()), ((HttpRequest) message).method());
            }
            this.channel.sendData(message).get(5, TimeUnit.SECONDS);
        }

        private void headers(Http2FrameStream stream, io.netty.handler.codec.http2.Http2Headers fields, boolean end) throws Exception {
            this.remote.writeAndFlush(new DefaultHttp2HeadersFrame(fields, end).stream(stream)).get(5, TimeUnit.SECONDS);
        }

        private void data(Http2FrameStream stream, byte[] bytes, boolean end) throws Exception {
            this.remote.writeAndFlush(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(bytes), end).stream(stream)).get(5, TimeUnit.SECONDS);
        }

        private void reset(int streamId, long errorCode) throws Exception {
            Http2ResetFrame frame = this.peerResets.poll(5, TimeUnit.SECONDS);
            assertNotNull(frame, this.errors.toString());
            assertEquals(streamId, frame.stream().id());
            assertEquals(errorCode, frame.errorCode());
        }

        private void barrier() throws Exception {
            long token = ++this.ping;
            this.remote.writeAndFlush(new DefaultHttp2PingFrame(token)).get(5, TimeUnit.SECONDS);
            assertEquals(Long.valueOf(token), this.pongs.poll(5, TimeUnit.SECONDS), this.errors.toString());
        }

        private void healthy() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertTrue(this.received.isEmpty(), this.received.toString());
            assertTrue(this.peerResets.isEmpty(), this.peerResets.toString());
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
                    if (this.listener != null) {
                        this.listener.close().sync();
                    }
                    this.eventLoop.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
                } finally {
                    HttpObject object;
                    while ((object = this.received.poll()) != null)
                        object.release();
                }
            }
        }
    }
}
