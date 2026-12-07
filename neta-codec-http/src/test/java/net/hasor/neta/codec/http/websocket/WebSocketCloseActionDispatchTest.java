/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpScope;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.h2.Http2StreamCloseEvent;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketCloseActionDispatchTest extends AbstractWebSocketTest {
    @Test
    public void upstreamProtocolErrorClosesHttp1Connection() throws Throwable {
        verifyUpstreamFailure(false);
    }

    @Test
    public void upstreamProtocolErrorOnlyResetsItsHttp2Stream() throws Throwable {
        verifyUpstreamFailure(true);
    }

    private void verifyUpstreamFailure(boolean http2) throws Throwable {
        autoCloseNeta(neta -> {
            AtomicInteger closeCode = new AtomicInteger();
            AtomicInteger closeFrames = new AtomicInteger();
            AtomicLong closeStream = new AtomicLong(-1);
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.context(HttpVersion.class, http2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1);
                ctx.context(HttpScope.class, http2 ? HttpScope.STREAM : HttpScope.CONNECTION);
                if (http2) {
                    ctx.context(PartitionKey.class, PartitionKey.newKey(7));
                }
                new WebSocketRegistry().attach(ctx).bind(ctx, http2 ? WebSocketRegistryKey.streamScope(7) : WebSocketRegistryKey.connectionScope(), MockWebSocketContext.server(WebSocketVersion.V13, "/chat"));
                ctx.addLastEncoder("capture-close", new ProtoHandler<WebSocketFrame, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketFrame> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            WebSocketFrame frame = src.takeMessage();
                            try {
                                assertEquals(WebSocketOpcode.CLOSE, frame.opcode());
                                closeCode.set((frame.content().getByte(0) & 255) << 8 | frame.content().getByte(1) & 255);
                                closeStream.set(frame.streamId());
                                closeFrames.incrementAndGet();
                            } finally {
                                frame.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
                ctx.addLastDecoder("upstream-error", new ProtoHandler<HttpObject, WebSocketFrame>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<WebSocketFrame> dst) {
                        if (!src.hasMore()) {
                            return ProtoStatus.Next;
                        }

                        src.takeMessage().release();
                        throw new WebSocketProtocolViolationException(WebSocketCode.PROTOCOL_ERROR, "invalid upstream frame");
                    }
                });
                ctx.addLast("messages", new WebSocketMessageDuplex(true, 128));
            }, VrtSoConfig.asServer());
            receiveAndIntBound(pipe, textFrame("invalid"));

            assertEquals(WebSocketCode.PROTOCOL_ERROR, closeCode.get());
            assertEquals(1, closeFrames.get());
            assertEquals(http2 ? 7 : 0, closeStream.get());
            if (http2) {
                assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                pipe.channel().fireEvent(Http2StreamCloseEvent.class, new Http2StreamCloseEvent(7, false).remote(false));

                assertTrue(waitUntil(() -> findEvent(pipe.channelEvents(), Http2ResetEvent.class) != null, 1000L));
                assertEquals(7, findEvent(pipe.channelEvents(), Http2ResetEvent.class).streamId());
                assertFalse(pipe.channel().isClose());
            } else {
                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000L));
            }
        });
    }

    @Test
    public void testHttp1TerminateClosesConnection() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.context(HttpVersion.class, HttpVersion.HTTP_1_1);
                ctx.context(HttpScope.class, HttpScope.CONNECTION);
                ctx.addLastDecoder("trigger", closeTrigger(WebSocketCloseType.TERMINATE, null));
            }, VrtSoConfig.asServer());

            receiveAndIntBound(pipe, textFrame("hello"));

            assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000L));
            assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
        });
    }

    @Test
    public void testHttp1SendCloseAndTerminateWaitsForFutureAndClosesConnection() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicReference<BasicFuture<Object>> futureRef = new AtomicReference<>();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.context(HttpVersion.class, HttpVersion.HTTP_1_1);
                ctx.context(HttpScope.class, HttpScope.CONNECTION);
                ctx.addLastDecoder("trigger", closeTrigger(WebSocketCloseType.SEND_CLOSE_AND_TERMINATE, futureRef));
            }, VrtSoConfig.asServer());

            receiveAndIntBound(pipe, textFrame("hello"));
            assertFalse(pipe.channel().isClose());

            BasicFuture<Object> future = futureRef.get();
            assertNotNull(future);
            future.completed(null);

            assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000L));
            assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
        });
    }

    @Test
    public void testHttp2StreamTerminatePublishesResetEvent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                ctx.context(HttpScope.class, HttpScope.STREAM);
                ctx.context(PartitionKey.class, PartitionKey.newKey(7));
                ctx.addLastDecoder("trigger", closeTrigger(WebSocketCloseType.TERMINATE, null));
            }, VrtSoConfig.asServer());

            receiveAndIntBound(pipe, textFrame("hello"));
            assertTrue(waitUntil(() -> findEvent(pipe.channelEvents(), Http2ResetEvent.class) != null, 1000L));

            Http2ResetEvent event = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
            assertNotNull(event);
            assertEquals(7, event.streamId());
            assertFalse(event.isRemote());
            assertFalse(pipe.channel().isClose());
            // One reset is published in each event direction.
            assertEquals(2, pipe.channelEvents().stream().filter(e -> e.getData() instanceof Http2ResetEvent).count());
        });
    }

    @Test
    public void testHttp2SendCloseAndTerminateWaitsForFuture() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicReference<BasicFuture<Object>> futureRef = new AtomicReference<>();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                ctx.context(HttpScope.class, HttpScope.STREAM);
                ctx.context(PartitionKey.class, PartitionKey.newKey(9));
                ctx.addLastDecoder("trigger", closeTrigger(WebSocketCloseType.SEND_CLOSE_AND_TERMINATE, futureRef));
            }, VrtSoConfig.asServer());

            receiveAndIntBound(pipe, textFrame("hello"));
            assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));

            BasicFuture<Object> future = futureRef.get();
            assertNotNull(future);
            future.completed(null);
            assertTrue(waitUntil(() -> findEvent(pipe.channelEvents(), Http2ResetEvent.class) != null, 1000L));

            Http2ResetEvent event = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
            assertNotNull(event);
            assertEquals(9, event.streamId());
            assertFalse(pipe.channel().isClose());
        });
    }

    private ProtoHandler<HttpObject, HttpObject> closeTrigger(WebSocketCloseType closeType, AtomicReference<BasicFuture<Object>> futureRef) {
        return new ProtoHandler<HttpObject, HttpObject>() {
            private int passes;

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                assertTrue(++this.passes < 10, "close event repeatedly woke receive processing");
                while (src.hasMore()) {
                    HttpObject msg = src.takeMessage();
                    if (msg != null) {
                        msg.release();
                    }
                }

                BasicFuture<Object> future = futureRef != null ? new BasicFuture<>() : null;
                if (futureRef != null) {
                    futureRef.set(future);
                }
                InternalUtils.executeCloseAction(context, closeType, future);
                return ProtoStatus.Next;
            }
        };
    }

    private static <T> T findEvent(Iterable<SoEvent> events, Class<T> eventType) {
        if (events == null) {
            return null;
        }

        for (SoEvent event : events) {
            if (event != null && eventType == event.getEventType()) {
                return eventType.cast(event.getData());
            }
        }

        return null;
    }
}
