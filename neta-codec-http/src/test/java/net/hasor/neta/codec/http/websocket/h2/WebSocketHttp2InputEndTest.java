/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.h2;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketHttp2InputEndTest extends AbstractWebSocketTest {
    @Test
    public void decoderPropagatesEmptyTerminalContent() throws Throwable {
        verify(false, false, true);
    }

    @Test
    public void duplexPropagatesEmptyTerminalContent() throws Throwable {
        verify(true, false, true);
    }

    @Test
    public void decoderPublishesFinalFrameBeforeInputEnd() throws Throwable {
        verify(false, true, true);
    }

    @Test
    public void duplexPublishesFinalFrameBeforeInputEnd() throws Throwable {
        verify(true, true, true);
    }

    @Test
    public void decoderNonterminalContentKeepsInputOpen() throws Throwable {
        verify(false, true, false);
    }

    @Test
    public void duplexNonterminalContentKeepsInputOpen() throws Throwable {
        verify(true, true, false);
    }

    @Test
    public void oneSlotOutputDrainsBothFramesBeforeInputEnd() throws Throwable {
        verifyPending(false, false);
    }

    @Test
    public void rejectedFinalFrameKeepsTheInputEndMarker() throws Throwable {
        verifyPending(true, false);
    }

    @Test
    public void truncatedSuffixIsReportedAfterTheCompletePrefix() throws Throwable {
        verifyPending(false, true);
    }

    @Test
    public void pipelineDeliversTheCompletePrefixBeforeReportingTruncation() throws Throwable {
        autoCloseNeta(manager -> {
            List<String> delivered = new ArrayList<>();
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                ctx.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                ctx.context(HttpScope.class, HttpScope.STREAM);
                ctx.addLastDecoder("frames", new WebSocketFrameDecoder(WebSocketVersion.V13));
                ctx.addLastDecoder("application", new ProtoHandler<WebSocketFrame, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketFrame> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            assertPayload(src.takeMessage(), 'A');
                            delivered.add("frame");
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                        assertInstanceOf(SoInputCloseException.class, error);
                        delivered.add("truncation");
                        holder.clear();
                        return ProtoStatus.Next;
                    }
                });
            }, VrtSoConfig.asClient());

            byte[] payload = { (byte) 0x81, 1, 'A', (byte) 0x81 };
            pipe.channel().receiveData(new DefaultLastHttpContent(ByteBuf.wrap(payload)).streamId(3));
            assertEquals(List.of("frame", "truncation"), delivered);
        });
    }

    @Test
    public void inputFailureBeforeCloseTerminatesTheStream() throws Throwable {
        verifyInputFailure(false);
    }

    @Test
    public void inputFailureAfterClosePreservesTheClosingState() throws Throwable {
        verifyInputFailure(true);
    }

    private void verifyInputFailure(boolean closing) throws Throwable {
        autoCloseNeta(manager -> {
            ProtoContext[] context = new ProtoContext[1];
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                context[0] = ctx;
                ctx.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                ctx.context(HttpScope.class, HttpScope.STREAM);
                ctx.context(PartitionKey.class, PartitionKey.newKey(3));
            }, VrtSoConfig.asClient());
            WebSocketMessageDecoder handler = new WebSocketMessageDecoder(true, 1024);
            AtomicInteger cleared = new AtomicInteger();

            try {
                if (closing) {
                    handler.onEvent(context[0], SoEventObject.of(pipe.channel(), WebSocketCloseEvent.class, new WebSocketCloseEvent(1000, "done").streamId(3)));
                }

                handler.onError(context[0], new SoInputCloseException("truncated trailing frame"), cleared::incrementAndGet);

                assertEquals(1, cleared.get());
                assertEquals(!closing, pipe.channelEvents().stream().anyMatch(e -> e.getData() instanceof Http2ResetEvent));
                assertFalse(pipe.channel().isClose());
            } finally {
                handler.onClose(context[0]);
                free(drainQueue(pipe.channelEvents()));
            }
        });
    }

    private void verifyPending(boolean reject, boolean truncated) throws Throwable {
        autoCloseNeta(manager -> {
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(manager, ctx -> {
                context[0] = ctx;
                ctx.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                ctx.context(HttpScope.class, HttpScope.STREAM);
            }, VrtSoConfig.asClient());

            InputEndTestSupport eofDriver = new InputEndTestSupport();
            WebSocketFrameDecoder decoder = new WebSocketFrameDecoder(WebSocketVersion.V13);
            ProtoQueue<HttpObject> src = new ProtoQueue<>(1);
            ProtoQueue<WebSocketFrame> dst = new ProtoQueue<>(1) {
                private boolean rejected;

                @Override
                public boolean offerMessage(WebSocketFrame frame) {
                    if (reject && !this.rejected) {
                        this.rejected = true;
                        return false;
                    }
                    return super.offerMessage(frame);
                }
            };

            byte[] bytes = reject ? new byte[] { (byte) 0x81, 1, 'A' } : truncated ? new byte[] { (byte) 0x81, 1, 'A', (byte) 0x81 } : new byte[] { (byte) 0x81, 1, 'A', (byte) 0x81, 1, 'B' };
            src.offerMessage(new DefaultLastHttpContent(ByteBuf.wrap(bytes)).streamId(3));
            try {
                assertEquals(ProtoStatus.Next, eofDriver.processMessages(decoder, context[0], src, dst));
                assertFalse(src.hasMore());
                if (reject) {
                    assertFalse(dst.hasMore());
                } else {
                    assertPayload(dst.takeMessage(), 'A');
                }

                if (truncated) {
                    assertThrows(SoInputCloseException.class, () -> eofDriver.processMessages(decoder, context[0], src, dst));
                } else {
                    assertEquals(ProtoStatus.Next, eofDriver.processMessages(decoder, context[0], src, dst));
                    assertPayload(dst.takeMessage(), reject ? 'A' : 'B');
                }
                assertFalse(dst.hasMore());
            } finally {
                decoder.onClose(context[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
            }
        });
    }

    private static void assertPayload(WebSocketFrame frame, char value) {
        assertNotNull(frame);
        try {
            assertEquals(3, frame.streamId());
            assertEquals(1, frame.content().readableBytes());
            assertEquals(value, frame.content().getByte(0));
        } finally {
            frame.release();
        }
    }

    private void verify(boolean duplex, boolean withFrame, boolean terminal) throws Throwable {
        autoCloseNeta(manager -> {
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(manager, ctx -> {
                context[0] = ctx;
                ctx.context(HttpVersion.class, HttpVersion.HTTP_2_0);
                ctx.context(HttpScope.class, HttpScope.STREAM);
            }, VrtSoConfig.asClient());

            InputEndTestSupport eofDriver = new InputEndTestSupport();
            WebSocketFrameDecoder decoder = new WebSocketFrameDecoder(WebSocketVersion.V13);
            WebSocketFrameDuplex pair = new WebSocketFrameDuplex(WebSocketVersion.V13);
            ProtoQueue<HttpObject> src = new ProtoQueue<>(1);
            ProtoQueue<WebSocketFrame> dst = new ProtoQueue<>(1);

            ByteBuf payload = ByteBuf.wrap(withFrame ? new byte[] { (byte) 0x81, 1, 'A' } : new byte[0]);
            HttpObject input = terminal ? new DefaultLastHttpContent(payload).streamId(3) : DefaultHttpByteBuf.newInstance(payload, 3);
            src.offerMessage(input);
            try {
                ProtoStatus status = duplex ? eofDriver.processMessages(pair, context[0], src, dst, new ProtoQueue<>(1), new ProtoQueue<>(1)) : eofDriver.processMessages(decoder, context[0], src, dst);
                assertFalse(src.hasMore());
                if (withFrame) {
                    WebSocketFrame frame = dst.takeMessage();
                    assertNotNull(frame);
                    try {
                        assertEquals(3, frame.streamId());
                        assertEquals(WebSocketOpcode.TEXT, frame.opcode());
                        assertEquals(1, frame.content().readableBytes());
                        assertEquals('A', frame.content().getByte(0));
                    } finally {
                        frame.release();
                    }
                }

                assertFalse(dst.hasMore());
                assertEquals(ProtoStatus.Next, status);
                assertEquals(terminal, eofDriver.isComplete(duplex ? pair : decoder), "HTTP/2 terminal content must end the WebSocket receive direction");
            } finally {
                decoder.onClose(context[0]);
                pair.onClose(context[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
            }
        });
    }
}
