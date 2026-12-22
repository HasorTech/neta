/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketHttp2ClosingTest extends AbstractWebSocketTest {
    @Test
    public void closeOutputWaitsForTheCloseFrameAndRetriesEndStreamOnce() throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> {
                context[0] = ctx;
                ctx.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                ctx.context(HttpScope.class, HttpScope.STREAM);
                ctx.context(PartitionKey.class, PartitionKey.newKey(7));
            }, VrtSoConfig.asServer());

            WebSocketFrameEncoder encoder = new WebSocketFrameEncoder(WebSocketVersion.V13);
            ProtoQueue<WebSocketFrame> frames = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> output = new ProtoQueue<>(1);
            try {
                // 请求先到，尚未编码 CLOSE 时不能发出 END_STREAM。
                SoEvent event = SoEventObject.of(context[0].getChannel(), InternalUtils.CloseOutputRequest.class, InternalUtils.CloseOutputRequest.INSTANCE);
                assertFalse(encoder.onEvent(context[0], event));
                encoder.onMessage(context[0], frames, output);
                assertFalse(output.hasMore());

                WebSocketFrame close = closeFrameEmpty();
                close.streamId(7);
                frames.offerMessage(close);
                encoder.onMessage(context[0], frames, output);
                assertInstanceOf(HttpByteBuf.class, output.peekMessage());
                output.takeMessage().release();

                // 队列恢复后只补一个空的结束标记。
                encoder.onMessage(context[0], frames, output);
                LastHttpContent end = assertInstanceOf(LastHttpContent.class, output.peekMessage());
                assertEquals(7, end.streamId());
                assertEquals(0, end.content().readableBytes());
                output.takeMessage().release();

                encoder.onMessage(context[0], frames, output);
                assertFalse(output.hasMore());
            } finally {
                frames.clearAndRelease();
                output.clearAndRelease();
                encoder.onClose(context[0]);
            }
        });
    }

    @Test
    public void connectionShutdownDuringCloseDoesNotResetTheActiveStream() throws Throwable {
        autoCloseNeta(neta -> {
            var attempted = new AtomicBoolean();
            var resets = new AtomicInteger();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                ctx.context(HttpScope.class, HttpScope.STREAM);
                ctx.context(PartitionKey.class, PartitionKey.newKey(1));
                ctx.addLastDecoder("close", (ProtoHandler<Boolean, Object>) (context, src, dst) -> {
                    if (src.hasMore()) {
                        src.takeMessage();
                        // The close subscriber shuts down the channel before END_STREAM can flush.
                        context.getChannel().close();
                        var encoder = new WebSocketFrameEncoder(WebSocketVersion.V13);
                        encoder.onEvent(context, SoEventObject.of(context.getChannel(), InternalUtils.CloseOutputRequest.class, InternalUtils.CloseOutputRequest.INSTANCE));
                        attempted.set(true);
                    }
                    return ProtoStatus.Next;
                });
            }, VrtSoConfig.asServer());
            pipe.channel().subscribeEvent(payload -> {
                if (payload.getEvent().getData() instanceof Http2ResetEvent) {
                    resets.incrementAndGet();
                }
            });
            receiveAndIntBound(pipe, true);
            pipe.channel().close().get(5, TimeUnit.SECONDS);
            assertTrue(attempted.get());
            assertEquals(0, resets.get());
        });
    }

    @Test
    public void terminalFrameSurvivesExtensionReplacementAndOutputRetry() throws Throwable {
        long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        autoCloseNeta(neta -> {
            ProtoQueue<WebSocketFrame> frames = new ProtoQueue<>(1);
            ProtoQueue<WebSocketFrame> transformed = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> output = new ProtoQueue<>(1);
            ProtoContext[] context = new ProtoContext[1];

            WebSocketExtensionResult result = new WebSocketExtensionResult("copy-control");
            WebSocketExtensionRuntime copier = new WebSocketExtensionRuntime() {
                @Override
                public WebSocketExtensionResult negotiatedExtension() {
                    return result;
                }

                @Override
                public boolean handlesInboundFrame(WebSocketFrame frame) {
                    return false;
                }

                @Override
                public boolean handlesOutboundFrame(WebSocketFrame frame) {
                    return true;
                }

                @Override
                public WebSocketFrame decodeFrame(ProtoContext ctx, WebSocketFrame frame) {
                    return frame;
                }

                @Override
                public WebSocketFrame encodeFrame(ProtoContext ctx, WebSocketFrame frame) {
                    WebSocketFrame copy = WebSocketUtils.closeFrame(false, null, frame.content().copy());
                    copy.streamId(frame.streamId());
                    return copy;
                }
            };

            CountDownLatch frameReady = new CountDownLatch(1);
            openVirtualPipe(neta, ctx -> {
                context[0] = ctx;
                ctx.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                ctx.context(HttpScope.class, HttpScope.STREAM);
                ctx.context(PartitionKey.class, PartitionKey.newKey(7));
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.streamScope(7), new WebSocketContextImpl(true, null, 13, "/close", "localhost", null, Collections.singletonList(result), Collections.singletonList(copier), null, null, null));
                ctx.addLastEncoder("hold-frames", new ProtoHandler<WebSocketFrame, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext endpoint, ProtoRcvQueue<WebSocketFrame> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            assertTrue(frames.offerMessage(src.takeMessage()));
                            frameReady.countDown();
                        }
                        return ProtoStatus.Next;
                    }
                });
                ctx.addLastEncoder("messages", new WebSocketMessageEncoder());
            }, VrtSoConfig.asServer());

            WebSocketExtensionDuplex extension = new WebSocketExtensionDuplex();
            WebSocketFrameEncoder encoder = new WebSocketFrameEncoder(WebSocketVersion.V13);
            ProtoQueue<WebSocketFrame> unused = new ProtoQueue<>(1);

            try {
                InternalUtils.sendCloseReply(context[0], InternalWebSocketMessage.of(7, WebSocketOpcode.CLOSE, ByteBuf.wrap(new byte[] { 3, (byte) 232 })), false);
                assertTrue(frameReady.await(3, TimeUnit.SECONDS));
                WebSocketFrame original = frames.peekMessage();
                assertNotNull(original);
                extension.onMessage(context[0], false, unused, unused, frames, transformed);
                assertNotSame(original, transformed.peekMessage());

                // Keep the terminal frame queued during the first write attempt.
                DefaultHttpByteBuf blocker = DefaultHttpByteBuf.newInstance(ByteBuf.EMPTY, 7);
                output.offerMessage(blocker);
                encoder.onMessage(context[0], transformed, output);

                assertEquals(1, transformed.queueSize());
                assertSame(blocker, output.takeMessage());
                blocker.release();

                encoder.onMessage(context[0], transformed, output);
                HttpObject encoded = output.takeMessage();
                try {
                    assertInstanceOf(LastHttpContent.class, encoded);
                    assertEquals(7, encoded.streamId());
                    assertArrayEquals(new byte[] { (byte) 0x88, 2, 3, (byte) 232 }, ((HttpContent) encoded).content().asByteArray());
                } finally {
                    if (encoded != null) {
                        encoded.release();
                    }
                }

                WebSocketFrame ordinaryFrame = WebSocketUtils.closeFrame(false, null, ByteBuf.EMPTY);
                ordinaryFrame.streamId(7);
                transformed.offerMessage(ordinaryFrame);
                encoder.onMessage(context[0], transformed, output);
                HttpObject ordinary = output.takeMessage();
                try {
                    assertInstanceOf(HttpByteBuf.class, ordinary, "consumed terminal identity must not tag a recycled frame");
                } finally {
                    if (ordinary != null) {
                        ordinary.release();
                    }
                }
            } finally {
                frames.clearAndRelease();
                transformed.clearAndRelease();
                output.clearAndRelease();
                unused.clearAndRelease();
                extension.onClose(context[0]);
                encoder.onClose(context[0]);
                InternalUtils.clearCloseState(context[0]);
            }
        });
        assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }
}
