/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.interop;
import java.net.InetSocketAddress;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpClientDuplex;
import net.hasor.neta.codec.http.real.websocket.EmbeddedWebSocketServer;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class WebSocketControlReplyOwnershipInteropTest {
    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJavaWebSocketCloseReleasesReplyWhenApplicationClosesFirst() throws Exception {
        verifyRejectedCloseReply(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJavaWebSocketCloseReleasesReplyWhenOnlyOutputIsShuttingDown() throws Exception {
        verifyRejectedCloseReply(true);
    }

    private void verifyRejectedCloseReply(boolean shutdownOutput) throws Exception {
        long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        CompletableFuture<Void> ready = new CompletableFuture<>();
        CompletableFuture<Integer> closed = new CompletableFuture<>();
        NetManager manager = new NetManager();

        try (EmbeddedWebSocketServer peer = new EmbeddedWebSocketServer(0)) {
            peer.start();
            peer.awaitStarted();
            int port = peer.getPort();
            manager.connectSync(new InetSocketAddress("127.0.0.1", port), ctx -> {
                ctx.addLast("http", new HttpClientDuplex());
                ctx.addLast("handshake", new WebSocketClientHandshakeDuplex(WebSocketVersion.V13, new WebSocketAutoHandshakeConfig("ws://127.0.0.1:" + port + "/chat")));
                ctx.addLast("frames", new WebSocketFrameDuplex(WebSocketVersion.V13));
                ctx.addLast("messages", new WebSocketMessageDuplex());
                ctx.addLastDecoder("application", new ProtoHandler<WebSocketMessage, Object>() {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof WebSocketHandshakeEvent) {
                            ready.complete(null);
                        }
                        if (event.getData() instanceof WebSocketCloseEvent) {
                            // The CLOSE reply is sent after the event. Both operations reject that write.
                            if (shutdownOutput) {
                                context.getChannel().shutdownOutput();
                            } else {
                                context.getChannel().close();
                            }
                            closed.complete(((WebSocketCloseEvent) event.getData()).statusCode());
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                        WebSocketMessage message;
                        while ((message = src.takeMessage()) != null)
                            message.release();

                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            ready.get(5, TimeUnit.SECONDS);
            peer.awaitOpen();
            assertEquals(1, peer.getConnections().size());
            peer.getConnections().iterator().next().close(1000, "peer closing");
            assertEquals(Integer.valueOf(1000), closed.get(5, TimeUnit.SECONDS));
        } finally {
            manager.shutdown();
        }
        assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "closed native connection must not retain a rejected reply");
    }
}
