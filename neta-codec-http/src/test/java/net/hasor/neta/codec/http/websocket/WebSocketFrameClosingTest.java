/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SoEventObject;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketFrameClosingTest extends AbstractWebSocketTest {
    @Test
    public void acknowledgmentAfterCloseWaitsForOutputSpace() throws Throwable {
        verify(false, false, false);
    }

    @Test
    public void earlyAcknowledgmentCannotOvertakeClose() throws Throwable {
        verify(true, false, false);
    }

    @Test
    public void rejectedEndIsRetriedExactlyOnce() throws Throwable {
        verify(false, true, false);
    }

    @Test
    public void pipelineCloseDiscardsPendingEnd() throws Throwable {
        verify(false, false, true);
    }

    private void verify(boolean early, boolean reject, boolean abort) throws Throwable {
        autoCloseNeta(manager -> {
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(manager, ctx -> {
                context[0] = ctx;
                ctx.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                ctx.context(HttpScope.class, HttpScope.STREAM);
                ctx.context(PartitionKey.class, PartitionKey.newKey(3));
            }, VrtSoConfig.asServer());
            WebSocketFrameEncoder encoder = new WebSocketFrameEncoder(WebSocketVersion.V13);
            ProtoQueue<WebSocketFrame> src = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> dst = new ProtoQueue<>(1) {
                private boolean rejectEnd = reject;

                @Override
                public boolean offerMessage(HttpObject object) {
                    if (object instanceof LastHttpContent && this.rejectEnd) {
                        this.rejectEnd = false;
                        return false;
                    }
                    return super.offerMessage(object);
                }
            };
            ByteBuf payload = ByteBuf.wrap(new byte[] { 3, (byte) 232 });

            try {
                if (early) {
                    requestEnd(encoder, context[0]);
                    encoder.onMessage(context[0], src, dst);
                    assertFalse(dst.hasMore(), "END cannot precede the local CLOSE");
                }
                WebSocketFrame closeFrame = WebSocketUtils.closeFrame(false, null, payload.retain());
                closeFrame.streamId(3);
                src.offerMessage(closeFrame);
                encoder.onMessage(context[0], src, dst);
                if (!early) {
                    requestEnd(encoder, context[0]);
                }
                encoder.onMessage(context[0], src, dst);
                HttpObject close = dst.takeMessage();
                assertNotNull(close);
                try {
                    assertFalse(close instanceof LastHttpContent);
                    ByteBuf bytes = ((HttpByteBuf) close).content();
                    assertEquals(4, bytes.readableBytes());
                    assertEquals((byte) 0x88, bytes.getByte(0));
                    assertEquals(3, close.streamId());
                } finally {
                    close.release();
                }
                assertEquals(1, payload.refCnt());
                if (abort) {
                    encoder.onClose(context[0]);
                }
                encoder.onMessage(context[0], src, dst);
                if (reject) {
                    assertFalse(dst.hasMore());
                    encoder.onMessage(context[0], src, dst);
                }
                if (!abort) {
                    HttpObject end = dst.takeMessage();
                    assertNotNull(end);
                    try {
                        assertInstanceOf(LastHttpContent.class, end);
                        assertEquals(3, end.streamId());
                        assertEquals(0, ((LastHttpContent) end).content().readableBytes());
                    } finally {
                        end.release();
                    }
                    requestEnd(encoder, context[0]);
                }
                encoder.onMessage(context[0], src, dst);
                assertFalse(dst.hasMore(), "END is emitted once");
            } finally {
                encoder.onClose(context[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                payload.release();
            }
        });
    }

    private static void requestEnd(WebSocketFrameEncoder encoder, ProtoContext context) {
        assertFalse(encoder.onEvent(context, SoEventObject.of(context.getChannel(), InternalUtils.CloseOutputRequest.class, InternalUtils.CloseOutputRequest.INSTANCE)));
    }
}
