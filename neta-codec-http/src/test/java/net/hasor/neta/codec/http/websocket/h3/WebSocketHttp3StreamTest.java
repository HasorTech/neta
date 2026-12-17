/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.h3;
import java.net.InetSocketAddress;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3Context;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class WebSocketHttp3StreamTest {
    @Test
    void extendedConnectAndCloseAreScopedToEachRequestStream() throws Exception {
        try (var server = new NetManager(); var client = new NetManager()) {
            var config = QuicProvider.newConfig();
            config.setTicketPolicy(QuicTicketPolicy.REJECT);
            var listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pipeline(true), config);
            var connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pipeline(false), QuicProvider.newConfig());
            Http3Context http = connection.findProtoContext(Http3Context.class);
            while (!http.isReady() && !http.isFailed()) {
                Thread.sleep(10);
            }
            assertTrue(http.enableConnectProtocol());

            // Stream zero is valid. A subsequent stream must not reuse the first handshake or its CLOSE state.
            for (long id : new long[] { 0, 4 }) {
                var stream = connection.newBidiStreamSync();
                assertEquals(id, stream.getStreamId());
                var opened = new ArrayBlockingQueue<WebSocketHandshakeEvent>(1);
                var closed = new ArrayBlockingQueue<Integer>(1);
                var finished = new ArrayBlockingQueue<Boolean>(1);
                stream.onClose(ch -> finished.offer(true));
                stream.subscribeEvent(p -> {
                    if (p.getEvent().getData() instanceof WebSocketHandshakeEvent event) {
                        opened.offer(event);
                    } else if (p.getEvent().getData() instanceof WebSocketCloseEvent event) {
                        closed.offer(event.statusCode());
                    }
                });
                var request = WebSocketUtils.createHttp3Handshake(WebSocketVersion.V13, "ws://localhost/mqtt");
                request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "mqtt");
                assertNull(request.getString(HttpHeaderNames.UPGRADE));
                assertNull(request.getString(HttpHeaderNames.SEC_WEBSOCKET_KEY));
                stream.sendData(request).get(5, TimeUnit.SECONDS);
                WebSocketHandshakeEvent handshake = opened.poll(5, TimeUnit.SECONDS);
                assertNotNull(handshake);
                assertEquals(id, handshake.streamId());
                assertEquals(HttpVersion.HTTP_3_0, handshake.requestProtocolVersion());
                assertEquals(HttpMethod.CONNECT, handshake.requestMethod());
                assertEquals("mqtt", handshake.subProtocol());
                assertTrue(WebSocketUtils.isReady(stream));

                stream.sendData(ByteBuf.wrap(new byte[] { (byte) id })).get(5, TimeUnit.SECONDS);
                assertEquals(1000, closed.poll(5, TimeUnit.SECONDS));
                assertEquals(Boolean.TRUE, finished.poll(5, TimeUnit.SECONDS));
                assertFalse(connection.isClose());
                assertFalse(http.isFailed());
            }
        }
    }

    private static ProtoInitializer pipeline(boolean server) {
        return Http3ConnectionHandler.withDefaults(null, ctx -> {
            if (!(ctx.getChannel() instanceof QuicStreamChannel stream) || !stream.isBidi()) {
                return;
            }

            ctx.<HttpObject, HttpObject>nextRouteAsStatic("ws-route", "http", routes -> {
                var control = routes.control();
                routes.branchByInitializer("http", http -> {
                    if (server) {
                        http.addLast(new WebSocketServerUpgradeRouteDuplex(control, WebSocketVersion.V13, "ws", (context, request, reply) -> {
                            var headers = new DefaultHttpHeaders();
                            try {
                                headers.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "mqtt");
                                reply.accept(headers);
                            } finally {
                                headers.release();
                            }
                        }));
                    } else {
                        http.addLast(new WebSocketClientUpgradeRouteDuplex(control, WebSocketVersion.V13, "ws"));
                    }
                });
                routes.branchByInitializer("ws", ws -> {
                    ws.addLast(new WebSocketFrameDuplex(WebSocketVersion.V13));
                    ws.addLast(new WebSocketMessageDuplex());
                    ws.addLast(new WebSocketMessageByteBufDuplex());
                    if (server) {
                        ws.addLastDecoder("close", (ProtoHandler<ByteBuf, Object>) (context, source, target) -> {
                            while (source.hasMore()) {
                                var bytes = source.takeMessage();
                                try {
                                    if (bytes.readableBytes() == 1 && bytes.getByte(0) == stream.getStreamId()) {
                                        context.fireEventSnd(WebSocketCloseEvent.class, new WebSocketCloseEvent(1000, null));
                                    }
                                } finally {
                                    bytes.release();
                                }
                            }
                            return ProtoStatus.Next;
                        });
                    }
                });
            });
        });
    }
}
