/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.upgrade;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.*;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.ReferenceCountUtil;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},staged={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ConnectRejectionInteropTest {
    private static final byte[] OPTIMISTIC = "GET /not-a-request HTTP/1.1\r\nHost: localhost\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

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

    public Http1ConnectRejectionInteropTest(String transport, boolean oneSlot, boolean staged) {
        this.transport = transport;
        this.oneSlot = oneSlot;
        this.staged = staged;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeClientSeesCompleteRejectionAndEofWithoutAnotherDispatch() throws Exception {
        reject(OPTIMISTIC);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeClientWithoutOptimisticDataAlsoSeesEof() throws Exception {
        reject(new byte[0]);
    }

    private void reject(byte[] bytes) throws Exception {
        for (boolean halfClose : StringUtils.equals(transport, "TCP") ? new boolean[] { false, true } : new boolean[] { false }) {
            try (Peer peer = new Peer()) {
                peer.connect(bytes);
                if (halfClose) {
                    ((SocketChannel) peer.client).shutdownOutput().get(5, TimeUnit.SECONDS);
                    assertTrue(peer.inputEnd.await(5, TimeUnit.SECONDS), "server did not observe input EOF");
                }
                peer.respond(HttpStatus.PROXY_AUTHENTICATION_REQUIRED, "denied");
                Reply reply = peer.reply();
                assertEquals(407, reply.status);
                assertEquals(List.of("Basic realm=\"proxy\""), reply.challenges);
                assertEquals("denied", reply.body);
                assertFalse(reply.keepAlive, "rejection advertised a persistent connection");
                peer.client.closeFuture().get(5, TimeUnit.SECONDS);

                assertEquals(List.of("CONNECT target.example:443"), new ArrayList<>(peer.requests));
                assertTrue(peer.opaque.isEmpty());

                peer.healthy();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void blockedRejectionBodyMustDrainBeforeEof() throws Exception {
        try (Peer peer = new Peer(true)) {
            peer.connect(OPTIMISTIC);
            CompletableFuture<Void> sending = CompletableFuture.runAsync(() -> {
                try {
                    peer.respond(HttpStatus.PROXY_AUTHENTICATION_REQUIRED, "denied");
                } catch (Exception e) {
                    throw new CompletionException(e);
                }
            });
            try {
                assertTrue(peer.gate.blocked.await(5, TimeUnit.SECONDS), "body did not reach the output gate");
                assertTrue(peer.gate.closing.await(5, TimeUnit.SECONDS), "terminal response did not initiate close");
                assertFalse(peer.client.closeFuture().isDone(), "peer EOF overtook the blocked response");
                assertTrue(peer.replies.isEmpty(), "incomplete response was published");
                assertTrue(peer.bodies.stream().anyMatch(body -> body.refCnt() > 0));
            } finally {
                peer.gate.open = true;
                sending.get(5, TimeUnit.SECONDS);
            }
            Reply reply = peer.reply();
            assertEquals(407, reply.status);
            assertEquals(List.of("Basic realm=\"proxy\""), reply.challenges);
            assertEquals("denied", reply.body);
            assertFalse(reply.keepAlive);
            peer.client.closeFuture().get(5, TimeUnit.SECONDS);

            assertEquals(List.of("CONNECT target.example:443"), new ArrayList<>(peer.requests));
            assertTrue(peer.opaque.isEmpty());

            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void acceptedConnectResumesAlreadyBufferedBytesAsOpaqueData() throws Exception {
        accepted(HttpStatus.OK, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void negotiatedUpgradeResumesAlreadyBufferedProtocolInput() throws Exception {
        accepted(HttpStatus.SWITCHING_PROTOCOLS, true);
    }

    private void accepted(HttpStatus status, boolean upgrade) throws Exception {
        try (Peer peer = new Peer()) {
            peer.connect(OPTIMISTIC, upgrade);
            peer.respond(status, "");

            assertEquals(status.code(), peer.reply().status);
            assertArrayEquals(OPTIMISTIC, readBytes(peer.opaque, OPTIMISTIC.length));
            ByteBuf outgoing = ByteBuf.wrap(new byte[] { 'o', 'k', 0, -1 });
            peer.bodies.add(outgoing);
            peer.channel().sendData(DefaultHttpByteBuf.newInstance(outgoing, 0)).get(5, TimeUnit.SECONDS);

            assertArrayEquals(new byte[] { 'o', 'k', 0, -1 }, readBytes(peer.tunnel, 4));
            assertEquals(List.of("CONNECT target.example:443"), new ArrayList<>(peer.requests));
            assertTrue(peer.client.isOpen());
            // The send Future completes before its buffer-release finally block.
            peer.channel().flush().get(5, TimeUnit.SECONDS);
            peer.healthy();
        }
    }

    private static byte[] readBytes(LinkedBlockingQueue<byte[]> source, int length) throws Exception {
        byte[] result = new byte[length];
        int offset = 0;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);

        while (offset < length) {
            byte[] part = source.poll(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            assertNotNull(part, "incomplete tunnel payload");
            assertTrue(part.length <= length - offset, "unexpected tunnel payload");
            System.arraycopy(part, 0, result, offset, part.length);
            offset += part.length;
        }

        return result;
    }

    private final class Peer implements AutoCloseable {
        final NetManager                    manager   = new NetManager();
        final NioEventLoopGroup             eventLoop = new NioEventLoopGroup(1);
        final Queue<Throwable>              errors    = new ConcurrentLinkedQueue<>();
        final Queue<String>                 requests  = new ConcurrentLinkedQueue<>();
        final Queue<ByteBuf>                bodies    = new ConcurrentLinkedQueue<>();
        final LinkedBlockingQueue<byte[]>   opaque    = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<byte[]>   tunnel    = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Reply>    replies   = new LinkedBlockingQueue<>();
        final CompletableFuture<NetChannel> accepted  = new CompletableFuture<>();
        final CompletableFuture<Boolean>    requested = new CompletableFuture<>();
        final CountDownLatch                inputEnd  = new CountDownLatch(1);
        final BodyGate                      gate      = new BodyGate();
        Channel client;

        private Peer() throws Exception {
            this(false);
        }

        private Peer(boolean blockBody) throws Exception {
            InteropTls tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
            try {
                NetListen listener = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), context -> {
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    if (tls != null) {
                        SslConfig config = tls.netaConfig(true, "http/1.1");
                        config.setProtocols(new String[] { transport });
                        context.addLast("tls", limits, new SslDuplex(config));
                    }
                    if (blockBody) {
                        context.addLastEncoder("body-gate", limits, this.gate);
                    }
                    context.addLastDecoder("input-observer", limits, new ProtoHandler<ByteBuf, ByteBuf>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                            while (src.hasMore() && dst.hasSlot())
                                assertTrue(dst.offerMessage(src.takeMessage()));
                            return ProtoStatus.Next;
                        }

                        @Override
                        public boolean onEvent(ProtoContext ctx, SoEvent event) {
                            if (event.getData() instanceof SoInputCloseEvent) {
                                inputEnd.countDown();
                            }
                            return true;
                        }
                    });
                    context.addLast("http", limits, new HttpServerDuplex());
                    context.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                    context.addLastDecoder("application", limits, new ProtoHandler<HttpObject, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                HttpObject object = src.takeMessage();
                                try {
                                    if (tls != null) {
                                        assertEquals(transport, ctx.context(SslContext.class).getProtocol());
                                        assertEquals("http/1.1", ctx.context(SslContext.class).getApplicationProtocol());
                                    }
                                    assertFalse(object.isBad(), object.badReason());
                                    if (object instanceof FullHttpRequest request) {
                                        requests.add(request.method().name() + " " + request.uri());
                                        accepted.complete((NetChannel) ctx.getChannel());
                                        requested.complete(true);
                                    } else {
                                        assertInstanceOf(HttpByteBuf.class, object, object.getClass().getName());
                                        ByteBuf content = ((HttpByteBuf) object).content();
                                        byte[] bytes = new byte[content.readableBytes()];
                                        content.getBytes(0, bytes);
                                        opaque.add(bytes);
                                    }
                                } finally {
                                    object.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }

                        @Override
                        public ProtoStatus onError(ProtoContext ctx, Throwable failure, ProtoExceptionHolder holder) {
                            errors.add(failure);
                            return ProtoStatus.Next;
                        }
                    });
                }, SoConfig.TCP());
                int port = listener.getListenPort();

                this.client = new Bootstrap().group(this.eventLoop).channel(NioSocketChannel.class).handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel socket) {
                        if (tls != null) {
                            SSLEngine engine = tls.clientContext.createSSLEngine("localhost", port);
                            engine.setUseClientMode(true);
                            SSLParameters parameters = engine.getSSLParameters();
                            parameters.setProtocols(new String[] { transport });
                            parameters.setApplicationProtocols(new String[] { "http/1.1" });
                            parameters.setEndpointIdentificationAlgorithm("HTTPS");
                            engine.setSSLParameters(parameters);
                            socket.pipeline().addLast("tls", new SslHandler(engine));
                        }

                        socket.pipeline().addLast("http", new HttpClientCodec());
                        socket.pipeline().addLast("aggregate", new HttpObjectAggregator(65536));
                        socket.pipeline().addLast("capture", new ChannelInboundHandlerAdapter() {
                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object message) {
                                try {
                                    if (message instanceof io.netty.handler.codec.http.FullHttpResponse response) {
                                        assertTrue(response.decoderResult().isSuccess(), response.decoderResult().toString());
                                        replies.add(new Reply(response.status().code(), response.content().toString(StandardCharsets.US_ASCII), io.netty.handler.codec.http.HttpUtil.isKeepAlive(response), response.headers().getAll("Proxy-Authenticate")));
                                    } else {
                                        assertInstanceOf(io.netty.buffer.ByteBuf.class, message, message.getClass().getName());
                                        io.netty.buffer.ByteBuf buffer = (io.netty.buffer.ByteBuf) message;
                                        byte[] bytes = new byte[buffer.readableBytes()];
                                        buffer.readBytes(bytes);
                                        tunnel.add(bytes);
                                    }
                                } catch (Throwable failure) {
                                    errors.add(failure);
                                } finally {
                                    ReferenceCountUtil.release(message);
                                }
                            }

                            @Override
                            public void exceptionCaught(ChannelHandlerContext ctx, Throwable failure) {
                                errors.add(failure);
                            }
                        });
                    }
                }).connect("localhost", port).sync().channel();
                if (tls != null) {
                    SslHandler ssl = this.client.pipeline().get(SslHandler.class);
                    ssl.handshakeFuture().get(5, TimeUnit.SECONDS);

                    assertEquals(transport, ssl.engine().getSession().getProtocol());
                    assertEquals("http/1.1", ssl.engine().getApplicationProtocol());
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

        private void connect(byte[] optimistic) throws Exception {
            connect(optimistic, false);
        }

        private void connect(byte[] optimistic, boolean upgrade) throws Exception {
            io.netty.handler.codec.http.FullHttpRequest request = new io.netty.handler.codec.http.DefaultFullHttpRequest(io.netty.handler.codec.http.HttpVersion.HTTP_1_1, io.netty.handler.codec.http.HttpMethod.CONNECT, "target.example:443");
            request.headers().set("host", "target.example:443");
            if (upgrade) {
                request.headers().set("connection", "upgrade").set("upgrade", "tunnel/1");
            }
            this.client.eventLoop().submit(() -> {
                this.client.write(request);
                if (optimistic.length > 0) {
                    this.client.pipeline().context("http").write(Unpooled.wrappedBuffer(optimistic));
                }
                this.client.flush();
            }).get(5, TimeUnit.SECONDS);
            assertTrue(this.requested.get(5, TimeUnit.SECONDS));
        }

        private NetChannel channel() throws Exception {
            return this.accepted.get(5, TimeUnit.SECONDS);
        }

        private void respond(HttpStatus status, String text) throws Exception {
            ByteBuf body = StringUtils.isEmpty(text) ? ByteBuf.EMPTY : ByteBuf.wrap(text.getBytes(StandardCharsets.US_ASCII));
            if (StringUtils.isNotEmpty(text)) {
                this.bodies.add(body);
            }
            if (!staged) {
                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, body);
                if (status == HttpStatus.PROXY_AUTHENTICATION_REQUIRED) {
                    response.addHeader("proxy-authenticate", "Basic realm=\"proxy\"");
                }
                if (status == HttpStatus.SWITCHING_PROTOCOLS) {
                    response.addHeader("connection", "upgrade");
                    response.addHeader("upgrade", "tunnel/1");
                }
                if (StringUtils.isNotEmpty(text)) {
                    response.addHeader("content-length", Integer.toString(text.length()));
                }
                channel().sendData(response).get(5, TimeUnit.SECONDS);
            } else {
                DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                if (status == HttpStatus.PROXY_AUTHENTICATION_REQUIRED) {
                    fields.addHeader("proxy-authenticate", "Basic realm=\"proxy\"");
                }
                if (status == HttpStatus.SWITCHING_PROTOCOLS) {
                    fields.addHeader("connection", "upgrade");
                    fields.addHeader("upgrade", "tunnel/1");
                }
                if (StringUtils.isNotEmpty(text)) {
                    fields.addHeader("content-length", Integer.toString(text.length()));
                }
                channel().sendData(new DefaultHttpResponse(HttpVersion.HTTP_1_1, status)).get(5, TimeUnit.SECONDS);
                channel().sendData(fields).get(5, TimeUnit.SECONDS);
                assertFalse(channel().isClose());
                channel().sendData(new DefaultLastHttpContent(body)).get(5, TimeUnit.SECONDS);
            }
        }

        private Reply reply() throws Exception {
            Reply reply = this.replies.poll(5, TimeUnit.SECONDS);
            assertNotNull(reply, this.errors.toString());
            return reply;
        }

        private void healthy() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            for (ByteBuf body : this.bodies)
                assertEquals(0, body.refCnt());
        }

        @Override
        public void close() throws Exception {
            try {
                this.manager.shutdown();
            } finally {
                if (this.client != null) {
                    this.client.close().sync();
                }
                this.eventLoop.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
            }
            for (ByteBuf body : this.bodies)
                assertEquals(0, body.refCnt());
        }
    }

    private static final class BodyGate implements ProtoHandler<ByteBuf, ByteBuf> {
        final    CountDownLatch blocked = new CountDownLatch(1);
        final    CountDownLatch closing = new CountDownLatch(1);
        volatile boolean        open;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            while (src.hasMore() && dst.hasSlot()) {
                ByteBuf buffer = src.peekMessage();
                if (!this.open && buffer.readableBytes() == 6 && StringUtils.equals("denied", buffer.getString(0, 6, StandardCharsets.US_ASCII))) {
                    this.blocked.countDown();
                    if (context.getChannel().isClose()) {
                        this.closing.countDown();
                    }
                    return ProtoStatus.Next;
                }

                assertTrue(dst.offerMessage(src.takeMessage()));
            }
            return ProtoStatus.Next;
        }
    }

    private static final class Reply {
        private final int status;
        private final String body;
        private final boolean keepAlive;
        private final List<String> challenges;

        private Reply(int status, String body, boolean keepAlive, List<String> challenges) {
            this.status = status;
            this.body = body;
            this.keepAlive = keepAlive;
            this.challenges = challenges;
        }

        public int getStatus() {
            return this.status;
        }

        public String getBody() {
            return this.body;
        }

        public boolean isKeepAlive() {
            return this.keepAlive;
        }

        public List<String> getChallenges() {
            return this.challenges;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Reply other
                && this.status == other.status
                && java.util.Objects.equals(this.body, other.body)
                && this.keepAlive == other.keepAlive
                && java.util.Objects.equals(this.challenges, other.challenges);
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.status);
            hash = 31 * hash + java.util.Objects.hashCode(this.body);
            hash = 31 * hash + Boolean.hashCode(this.keepAlive);
            hash = 31 * hash + java.util.Objects.hashCode(this.challenges);
            return hash;
        }

        @Override
        public String toString() {
            return "Reply[status=" + this.status + ", body=" + this.body + ", keepAlive=" + this.keepAlive + ", challenges=" + this.challenges + "]";
        }
    }
}
