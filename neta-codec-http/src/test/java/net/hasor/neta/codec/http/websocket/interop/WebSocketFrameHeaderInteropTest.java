/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.interop;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketClientProtocolConfig;
import io.netty.handler.codec.http.websocketx.WebSocketClientProtocolHandler;
import io.netty.handler.ssl.SslHandler;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpByteBuf;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.http.websocket.frames.WebSocketFrameHeaderValidationTest;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},header={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class WebSocketFrameHeaderInteropTest {
    private static InteropTls tls;

    @BeforeAll
    public static void trust() throws Exception {
        tls = new InteropTls();
    }

    public static Collection<Object[]> modes() {
        List<Object[]> modes = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" })
            for (int header = 0; header < WebSocketFrameHeaderValidationTest.invalidHeaders().size(); header++)
                modes.add(new Object[] { transport, header });

        return modes;
    }

    private final String transport;
    private final int    header;

    public WebSocketFrameHeaderInteropTest(String transport, int header) {
        this.transport = transport;
        this.header = header;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedNativePeerHeaderFailsWithoutPayloadOrEof() throws Exception {
        long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        boolean secure = !StringUtils.equals("TCP", this.transport);
        byte[] header = WebSocketFrameHeaderValidationTest.invalidHeaders().get(this.header).clone();
        header[1] |= (byte) 128;
        CompletableFuture<Void> ready = new CompletableFuture<>();
        CompletableFuture<ProtoContext> endpoint = new CompletableFuture<>();
        CompletableFuture<Throwable> rejected = new CompletableFuture<>();
        CompletableFuture<Integer> peerClose = new CompletableFuture<>();
        AtomicInteger closeEncoded = new AtomicInteger();
        CountDownLatch arrived = new CountDownLatch(1);
        NetManager manager = new NetManager();
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        Channel peer = null;

        try {
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (secure) {
                    SslConfig config = tls.netaConfig(true);
                    config.setProtocols(new String[] { transport });
                    ctx.addLast("tls", new SslDuplex(config));
                }

                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLast("handshake", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13));
                ctx.addLastDecoder("observe-header", new ProtoHandler<HttpObject, HttpObject>() {
                    private int received;

                    @Override
                    public void onActive(ProtoContext context) {
                        endpoint.complete(context);
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                        while (src.hasMore() && dst.hasSlot()) {
                            HttpObject object = src.takeMessage();
                            this.received += ((HttpByteBuf) object).content().readableBytes();
                            assertTrue(dst.offerMessage(object));
                            if (this.received >= header.length) {
                                arrived.countDown();
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
                ctx.addLast("frames", new WebSocketFrameDuplex());
                ctx.addLastEncoder("observe-close", new ProtoHandler<WebSocketFrame, WebSocketFrame>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketFrame> src, ProtoSndQueue<WebSocketFrame> dst) {
                        while (src.hasMore() && dst.hasSlot()) {
                            WebSocketFrame frame = src.takeMessage();
                            if (frame.opcode() == WebSocketOpcode.CLOSE) {
                                closeEncoded.set((frame.content().getByte(0) & 255) << 8 | frame.content().getByte(1) & 255);
                            }
                            assertTrue(dst.offerMessage(frame));
                        }
                        return ProtoStatus.Next;
                    }
                });
                ctx.addLastDecoder("observe-error", new ProtoHandler<WebSocketFrame, WebSocketFrame>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketFrame> src, ProtoSndQueue<WebSocketFrame> dst) {
                        while (src.hasMore() && dst.hasSlot())
                            assertTrue(dst.offerMessage(src.takeMessage()));
                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext context, Throwable cause, ProtoExceptionHolder holder) {
                        rejected.complete(cause);
                        return ProtoStatus.Next;
                    }
                });
                ctx.addLast("messages", new WebSocketMessageDuplex(true, 65536));
                ctx.addLastDecoder("application", new ProtoHandler<WebSocketMessage, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore())
                            src.takeMessage().release();
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            URI uri = URI.create((secure ? "wss" : "ws") + "://localhost:" + listener.getListenPort() + "/headers");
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
                    channel.pipeline().addLast(new HttpClientCodec(), new HttpObjectAggregator(16384), new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelRead(ChannelHandlerContext ctx, Object message) {
                            if (message instanceof CloseWebSocketFrame) {
                                peerClose.complete(((CloseWebSocketFrame) message).statusCode());
                            }
                            ctx.fireChannelRead(message);
                        }
                    }, new WebSocketClientProtocolHandler(WebSocketClientProtocolConfig.newBuilder().webSocketUri(uri).build()), new ChannelInboundHandlerAdapter() {
                        @Override
                        public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
                            if (event == WebSocketClientProtocolHandler.ClientHandshakeStateEvent.HANDSHAKE_COMPLETE) {
                                ready.complete(null);
                            }
                            ctx.fireUserEventTriggered(event);
                        }

                        @Override
                        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                            ready.completeExceptionally(cause);
                            ctx.close();
                        }
                    });
                }
            }).connect("127.0.0.1", listener.getListenPort()).sync().channel();
            ready.get(5, TimeUnit.SECONDS);
            if (secure) {
                assertEquals(this.transport, peer.pipeline().get(SslHandler.class).engine().getSession().getProtocol());
            }
            // Keep the native handshake/TLS stack, then deliberately send only a malformed frame prefix.
            peer.writeAndFlush(Unpooled.wrappedBuffer(header)).sync();
            assertTrue(arrived.await(5, TimeUnit.SECONDS));
            synchronized (endpoint.get(5, TimeUnit.SECONDS).getChannel()) {
                assertTrue(rejected.isDone(), "the complete invalid prefix was processed without rejecting it");
                assertEquals(WebSocketCode.PROTOCOL_ERROR, closeEncoded.get(), "the message lifecycle must emit protocol close");
            }
            Throwable failure = rejected.get(5, TimeUnit.SECONDS);
            assertInstanceOf(WebSocketProtocolViolationException.class, failure, failure.toString());
            assertEquals(WebSocketCode.PROTOCOL_ERROR, ((WebSocketProtocolViolationException) failure).closeStatusCode());
            assertEquals(Integer.valueOf(WebSocketCode.PROTOCOL_ERROR), peerClose.get(5, TimeUnit.SECONDS));
            assertTrue(peer.closeFuture().await(5, TimeUnit.SECONDS), "protocol failure must close the native connection");
        } finally {
            if (peer != null) {
                peer.close().syncUninterruptibly();
            }
            group.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
            manager.shutdown();
            assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        }
    }
}
