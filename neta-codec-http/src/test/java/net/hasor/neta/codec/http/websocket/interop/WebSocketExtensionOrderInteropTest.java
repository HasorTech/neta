/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.interop;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketClientProtocolConfig;
import io.netty.handler.codec.http.websocketx.WebSocketClientProtocolHandler;
import io.netty.handler.codec.http.websocketx.extensions.*;
import io.netty.handler.ssl.SslHandler;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},reversed={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("cases")
public class WebSocketExtensionOrderInteropTest {
    private static InteropTls tls;
    private final  String     transport;
    private final  boolean    reversed;

    @BeforeAll
    public static void trust() throws Exception {
        tls = new InteropTls();
    }

    public static Collection<Object[]> cases() {
        return Arrays.asList(new Object[] { "TCP", false }, new Object[] { "TCP", true }, new Object[] { "TLSv1.2", false }, new Object[] { "TLSv1.2", true }, new Object[] { "TLSv1.3", false }, new Object[] { "TLSv1.3", true });
    }

    public WebSocketExtensionOrderInteropTest(String transport, boolean reversed) {
        this.transport = transport;
        this.reversed = reversed;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaDecodesNativeNettyExtensionsInReverseOrder() throws Exception {
        verify(true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeNettyDecodesNetaExtensionsInReverseOrder() throws Exception {
        verify(false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void immediatePeerCloseReleasesDecodedFrames() throws Exception {
        verify(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void truncatedNativeFrameFailsAtEof() throws Exception {
        verify(true, false, true);
    }

    private void verify(boolean nettySendsFirst, boolean orderlyClose) throws Exception {
        verify(nettySendsFirst, orderlyClose, false);
    }

    private void verify(boolean nettySendsFirst, boolean orderlyClose, boolean truncated) throws Exception {
        long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        boolean secure = !StringUtils.equals("TCP", this.transport);
        NetManager manager = new NetManager();
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        CompletableFuture<Void> ready = new CompletableFuture<>();
        CompletableFuture<ProtoContext> endpoint = new CompletableFuture<>();
        CompletableFuture<byte[]> serverReceived = new CompletableFuture<>();
        CompletableFuture<byte[]> peerReceived = new CompletableFuture<>();
        CompletableFuture<Integer> closeAcknowledgment = new CompletableFuture<>();
        AtomicBoolean truncateNextFrame = new AtomicBoolean();
        Channel peer = null;
        byte[] message = "order-sensitive-payload".getBytes(StandardCharsets.US_ASCII);

        try {
            OrderedTestExtension a = new OrderedTestExtension('A');
            OrderedTestExtension b = new OrderedTestExtension('B');
            String order = this.reversed ? b.extensionName() + ", " + a.extensionName() : a.extensionName() + ", " + b.extensionName();
            WebSocketSettings settings = WebSocketSettings.of(net.hasor.neta.codec.http.websocket.WebSocketVersion.V13).extensionSupport(a).extensionSupport(b).handshakeAuthorizer((scope, request, callback) -> {
                DefaultHttpHeaders headers = new DefaultHttpHeaders();
                headers.setHeader(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS, order);
                callback.accept(headers);
            });
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (secure) {
                    SslConfig config = tls.netaConfig(true);
                    config.setProtocols(new String[] { transport });
                    ctx.addLast("tls", new SslDuplex(config));
                }

                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLast("handshake", new WebSocketServerHandshakeDuplex(settings));
                ctx.addLast("frames", new WebSocketFrameDuplex());
                ctx.addLast("extensions", new WebSocketExtensionDuplex());
                ctx.addLast("messages", new WebSocketMessageDuplex(true, 65536));
                ctx.addLastDecoder("application", new ProtoHandler<WebSocketMessage, Object>() {
                    @Override
                    public void onActive(ProtoContext context) {
                        endpoint.complete(context);
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                        WebSocketMessage message;
                        while ((message = src.takeMessage()) != null) {
                            try {
                                assertEquals(WebSocketOpcode.BINARY, message.type());
                                byte[] data = new byte[message.content().readableBytes()];
                                message.content().getBytes(0, data);
                                serverReceived.complete(data);
                                if (!context.getChannel().isClose()) {
                                    context.sendData(WebSocketUtils.binaryMessage(ByteBuf.wrap(data)));
                                }
                            } finally {
                                message.release();
                            }
                        }

                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                        serverReceived.completeExceptionally(error);
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            URI uri = URI.create((secure ? "wss" : "ws") + "://localhost:" + listener.getListenPort() + "/order");
            peer = new Bootstrap().group(group).channel(NioSocketChannel.class).handler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel channel) {
                    if (secure) {
                        SSLEngine engine = tls.clientContext.createSSLEngine("localhost", listener.getListenPort());
                        engine.setUseClientMode(true);
                        engine.setEnabledProtocols(new String[] { transport });
                        SSLParameters parameters = engine.getSSLParameters();
                        parameters.setEndpointIdentificationAlgorithm("HTTPS");
                        engine.setSSLParameters(parameters);
                        channel.pipeline().addLast(new SslHandler(engine));
                    }
                    channel.pipeline().addLast(new ChannelOutboundHandlerAdapter() {
                        @Override
                        public void write(ChannelHandlerContext ctx, Object message, ChannelPromise promise) {
                            if (message instanceof io.netty.buffer.ByteBuf encoded && truncateNextFrame.compareAndSet(true, false)) {
                                io.netty.buffer.ByteBuf partial = encoded.readRetainedSlice(encoded.readableBytes() - 1);
                                encoded.release();
                                ctx.write(partial, promise);
                            } else {
                                ctx.write(message, promise);
                            }
                        }
                    });
                    channel.pipeline().addLast(new HttpClientCodec(), new HttpObjectAggregator(16384), new WebSocketClientExtensionHandler(handshaker('A'), handshaker('B')), new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelRead(ChannelHandlerContext ctx, Object message) {
                            if (message instanceof CloseWebSocketFrame) {
                                closeAcknowledgment.complete(((CloseWebSocketFrame) message).statusCode());
                            }
                            ctx.fireChannelRead(message);
                        }
                    }, new WebSocketClientProtocolHandler(WebSocketClientProtocolConfig.newBuilder().webSocketUri(uri).allowExtensions(true).build()), new SimpleChannelInboundHandler<BinaryWebSocketFrame>() {
                        @Override
                        public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
                            if (event == WebSocketClientProtocolHandler.ClientHandshakeStateEvent.HANDSHAKE_COMPLETE) {
                                ready.complete(null);
                            }
                            ctx.fireUserEventTriggered(event);
                        }

                        @Override
                        protected void channelRead0(ChannelHandlerContext ctx, BinaryWebSocketFrame frame) {
                            byte[] data = new byte[frame.content().readableBytes()];
                            frame.content().getBytes(frame.content().readerIndex(), data);
                            peerReceived.complete(data);
                        }

                        @Override
                        public void exceptionCaught(ChannelHandlerContext ctx, Throwable error) {
                            ready.completeExceptionally(error);
                            peerReceived.completeExceptionally(error);
                            ctx.close();
                        }
                    });
                }
            }).connect("127.0.0.1", listener.getListenPort()).sync().channel();
            ready.get(5, TimeUnit.SECONDS);

            assertNotNull(peer.pipeline().get(ADecoder.class));
            assertNotNull(peer.pipeline().get(BDecoder.class));
            if (secure) {
                assertEquals(this.transport, peer.pipeline().get(SslHandler.class).engine().getSession().getProtocol());
            }
            if (truncated) {
                truncateNextFrame.set(true);
                peer.writeAndFlush(new BinaryWebSocketFrame(Unpooled.wrappedBuffer(message))).sync();
                assertFalse(truncateNextFrame.get(), "the native frame bytes must have been truncated");
                if (secure) {
                    peer.pipeline().get(SslHandler.class).closeOutbound().sync();
                } else {
                    ((SocketChannel) peer).shutdownOutput().sync();
                }
                try {
                    serverReceived.get(5, TimeUnit.SECONDS);
                    fail("a truncated frame must fail instead of reaching the application");
                } catch (ExecutionException expected) {
                    assertInstanceOf(SoInputCloseException.class, expected.getCause(), expected.getCause().toString());
                }
            } else if (nettySendsFirst) {
                peer.writeAndFlush(new BinaryWebSocketFrame(Unpooled.wrappedBuffer(message))).sync();
                assertArrayEquals(message, serverReceived.get(5, TimeUnit.SECONDS));
            } else {
                endpoint.get(5, TimeUnit.SECONDS).sendData(WebSocketUtils.binaryMessage(ByteBuf.wrap(message))).get(5, TimeUnit.SECONDS);
            }
            if (!truncated) {
                assertArrayEquals(message, peerReceived.get(5, TimeUnit.SECONDS));
            }
            if (orderlyClose) {
                peer.writeAndFlush(new CloseWebSocketFrame(1000, "")).sync();
                assertEquals(Integer.valueOf(1000), closeAcknowledgment.get(5, TimeUnit.SECONDS));
                assertTrue(peer.closeFuture().await(5, TimeUnit.SECONDS), "peer must finish closing after the acknowledgment");
            }
        } finally {
            if (peer != null) {
                peer.close().syncUninterruptibly();
            }
            group.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
            manager.shutdown();
        }
        assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }

    private static WebSocketClientExtensionHandshaker handshaker(char prefix) {
        String name = "x-test-prefix-" + prefix;
        return new WebSocketClientExtensionHandshaker() {
            @Override
            public WebSocketExtensionData newRequestData() {
                return new WebSocketExtensionData(name, Map.of());
            }

            @Override
            public WebSocketClientExtension handshakeExtension(WebSocketExtensionData data) {
                if (!StringUtils.equals(name, data.name()) || !data.parameters().isEmpty()) {
                    return null;
                }
                return new WebSocketClientExtension() {
                    @Override
                    public int rsv() {
                        return prefix == 'A' ? 2 : 1;
                    }

                    @Override
                    public WebSocketExtensionEncoder newExtensionEncoder() {
                        return prefix == 'A' ? new AEncoder() : new BEncoder();
                    }

                    @Override
                    public WebSocketExtensionDecoder newExtensionDecoder() {
                        return prefix == 'A' ? new ADecoder() : new BDecoder();
                    }
                };
            }
        };
    }

    private abstract static class PrefixEncoder extends WebSocketExtensionEncoder {
        private final char prefix;

        private PrefixEncoder(char prefix) {
            this.prefix = prefix;
        }

        @Override
        public boolean acceptOutboundMessage(Object message) {
            return message instanceof BinaryWebSocketFrame;
        }

        @Override
        protected void encode(ChannelHandlerContext context, io.netty.handler.codec.http.websocketx.WebSocketFrame frame, List<Object> out) {
            io.netty.buffer.ByteBuf content = context.alloc().buffer(frame.content().readableBytes() + 1);
            content.writeByte(this.prefix);
            content.writeBytes(frame.content(), frame.content().readerIndex(), frame.content().readableBytes());
            out.add(new BinaryWebSocketFrame(frame.isFinalFragment(), frame.rsv() | (this.prefix == 'A' ? 2 : 1), content));
        }
    }

    private abstract static class PrefixDecoder extends WebSocketExtensionDecoder {
        private final char prefix;

        private PrefixDecoder(char prefix) {
            this.prefix = prefix;
        }

        @Override
        public boolean acceptInboundMessage(Object message) {
            return message instanceof BinaryWebSocketFrame;
        }

        @Override
        protected void decode(ChannelHandlerContext context, io.netty.handler.codec.http.websocketx.WebSocketFrame frame, List<Object> out) {
            int bit = this.prefix == 'A' ? 2 : 1;
            if ((frame.rsv() & bit) == 0 || !frame.content().isReadable() || frame.content().getUnsignedByte(frame.content().readerIndex()) != this.prefix) {
                throw new IllegalStateException("wrong native extension order");
            }

            out.add(new BinaryWebSocketFrame(frame.isFinalFragment(), frame.rsv() & ~bit, frame.content().retainedSlice(frame.content().readerIndex() + 1, frame.content().readableBytes() - 1)));
        }
    }

    private static final class AEncoder extends PrefixEncoder {
        private AEncoder() {
            super('A');
        }
    }

    private static final class BEncoder extends PrefixEncoder {
        private BEncoder() {
            super('B');
        }
    }

    private static final class ADecoder extends PrefixDecoder {
        private ADecoder() {
            super('A');
        }
    }

    private static final class BDecoder extends PrefixDecoder {
        private BDecoder() {
            super('B');
        }
    }
}
