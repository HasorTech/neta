/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import java.util.Collections;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketHttp2ClosingTest extends AbstractWebSocketTest {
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
                        }
                        return ProtoStatus.Next;
                    }
                });
                ctx.addLastEncoder("messages", new WebSocketOutboundHandler());
            }, VrtSoConfig.asServer());

            WebSocketExtensionDuplex extension = new WebSocketExtensionDuplex();
            WebSocketFrameEncoder encoder = new WebSocketFrameEncoder(WebSocketVersion.V13);
            ProtoQueue<WebSocketFrame> unused = new ProtoQueue<>(1);

            try {
                InternalUtils.sendCloseReply(context[0], InternalWebSocketMessage.of(7, WebSocketOpcode.CLOSE, ByteBuf.wrap(new byte[] { 3, (byte) 232 })), false);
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
