/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.message;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEventObject;
import net.hasor.neta.channel.SoInputCloseException;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.http.InputEndTestSupport;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "aggregate={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class WebSocketInboundBackpressureTest {
    private final InputEndTestSupport eofDriver = new InputEndTestSupport();

    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean aggregate;

    public WebSocketInboundBackpressureTest(boolean aggregate) {
        this.aggregate = aggregate;
    }

    @Test
    public void fullOutputPreservesInput() throws Throwable {
        verify(false, true, false, false);
    }

    @Test
    public void oneSlotPreservesMessagesAndFragments() throws Throwable {
        verify(false, false, false, false);
    }

    @Test
    public void rejectedOfferResumesWithoutRevalidatingUtf8() throws Throwable {
        verify(true, false, false, false);
    }

    @Test
    public void closeReleasesRejectedOutput() throws Throwable {
        verify(true, false, true, false);
    }

    @Test
    public void thrownOfferReleasesGeneratedMessage() throws Throwable {
        verify(false, false, false, true);
    }

    @Test
    public void eofWaitsForRejectedMessage() throws Throwable {
        verifyEof(false, false);
    }

    @Test
    public void duplexEofWaitsForRejectedMessage() throws Throwable {
        verifyEof(true, false);
    }

    @Test
    public void eofRejectsPartialMessage() throws Throwable {
        verifyEof(false, true);
    }

    @Test
    public void duplexEofRejectsPartialMessage() throws Throwable {
        verifyEof(true, true);
    }

    @Test
    public void closeEventDiscardsRejectedMessage() throws Throwable {
        verifyCloseEvent(true);
    }

    @Test
    public void closeEventReleasesUnfinishedAggregation() throws Throwable {
        verifyCloseEvent(false);
    }

    private void verifyCloseEvent(boolean pending) throws Throwable {
        WebSocketMessageDecoder handler = new WebSocketMessageDecoder(this.aggregate, 128);
        ProtoQueue<WebSocketFrame> src = new ProtoQueue<>(1);
        Output dst = new Output();

        ByteBuf payload = ByteBuf.wrap(new byte[] { 65 });
        payload.retain();
        src.offerMessage(WebSocketUtils.textFrame(pending, false, null, payload));
        try {
            dst.reject = pending;
            handler.onMessage(null, src, dst);

            handler.onEvent(null, SoEventObject.of(null, WebSocketCloseEvent.class, new WebSocketCloseEvent(1000, "closed")));
            dst.clearAndRelease();

            assertEquals(1, payload.refCnt(), "close notification must release unexposed message state");

            handler.onMessage(null, src, dst);
            assertFalse(dst.hasMore(), "discarded data must not be republished after close");
        } finally {
            handler.onClose(null);
            src.clearAndRelease();
            dst.clearAndRelease();
            while (payload.refCnt() > 1)
                payload.release();
            payload.release();
        }
    }

    private void verifyEof(boolean duplex, boolean partial) throws Throwable {
        WebSocketMessageDecoder handler = new WebSocketMessageDecoder(this.aggregate, 128);
        WebSocketMessageDuplex pair = new WebSocketMessageDuplex(this.aggregate, 128);
        ProtoQueue<WebSocketFrame> src = new ProtoQueue<>(1);
        Output dst = new Output();

        ByteBuf payload = ByteBuf.wrap(new byte[] { 65 });
        payload.retain();
        src.offerMessage(WebSocketUtils.textFrame(!partial, false, null, payload));
        try {
            dst.reject = !partial;
            if (duplex) {
                pair.onMessage(null, true, src, dst, null, null);
            } else {
                handler.onMessage(null, src, dst);
            }
            assertFalse(src.hasMore());
            if (partial) {

                assertThrows(SoInputCloseException.class, () -> {
                    if (duplex) {
                        eofDriver.process(pair, null, src, dst, null, null);
                    } else {
                        eofDriver.process(handler, null, src, dst);
                    }
                });
            } else {
                assertEquals(ProtoStatus.Next, duplex ? eofDriver.process(pair, null, src, dst, null, null) : eofDriver.process(handler, null, src, dst));
                dst.discard("reserved");
                assertEquals(ProtoStatus.Next, duplex ? eofDriver.process(pair, null, src, dst, null, null) : eofDriver.process(handler, null, src, dst));
                WebSocketMessage message = dst.takeMessage();
                assertNotNull(message);
                try {
                    assertEquals(65, message.content().getByte(0));
                } finally {
                    message.release();
                }
            }
            dst.clearAndRelease();

            assertEquals(1, payload.refCnt());
        } finally {
            handler.onClose(null);
            pair.onClose(null);
            src.clearAndRelease();
            dst.clearAndRelease();
            while (payload.refCnt() > 1)
                payload.release();
            payload.release();
        }
    }

    private void verify(boolean reject, boolean prefilled, boolean closeEarly, boolean throwing) throws Throwable {
        WebSocketMessageDecoder handler = new WebSocketMessageDecoder(this.aggregate, 128);
        ProtoQueue<WebSocketFrame> src = new ProtoQueue<>(4);
        Output dst = new Output();
        List<ByteBuf> payloads = new ArrayList<>();
        byte[][] parts = { { (byte) 0xe4 }, { (byte) 0xbd }, { (byte) 0xa0 }, { 0, (byte) 255 } };

        for (int i = 0; i < parts.length; i++) {
            ByteBuf payload = ByteBuf.wrap(parts[i]);
            payloads.add(payload.retain());
            WebSocketFrame frame = i == 0 ? WebSocketUtils.textFrame(false, false, null, payload) : i == 3 ? WebSocketUtils.binaryFrame(true, false, null, payload) : WebSocketUtils.continuationFrame(i == 2, false, null, payload);
            frame.streamId(7);
            assertTrue(src.offerMessage(frame));
        }
        try {
            if (prefilled) {
                assertTrue(dst.offerMessage(WebSocketUtils.textMessage(ByteBuf.EMPTY)));
            }
            dst.reject = reject;
            dst.throwing = throwing;
            if (throwing) {
                assertThrows(IllegalStateException.class, () -> handler.onMessage(null, src, dst));
            } else {
                handler.onMessage(null, src, dst);
                if (prefilled) {
                    assertEquals(4, src.queueSize(), "a full destination must not consume data frames");
                    dst.takeMessage().release();
                }
                if (reject) {
                    assertFalse(dst.hasMore());
                    dst.discard("reserved");
                }
                if (!closeEarly) {
                    List<Integer> sequences = new ArrayList<>();
                    List<WebSocketOpcode> types = new ArrayList<>();
                    java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();

                    for (int i = 0; i < 8; i++) {
                        if (dst.hasMore()) {
                            WebSocketMessage msg = dst.takeMessage();
                            try {
                                sequences.add(msg.sequence());
                                types.add(msg.type());
                                assertEquals(7, msg.streamId());
                                byte[] value = new byte[msg.content().readableBytes()];
                                msg.content().getBytes(0, value, 0, value.length);
                                bytes.writeBytes(value);
                            } finally {
                                msg.release();
                            }
                        }
                        handler.onMessage(null, src, dst);
                    }

                    assertEquals(this.aggregate ? List.of(-1, -1) : List.of(0, 1, -1, -1), sequences);
                    assertEquals(this.aggregate ? List.of(WebSocketOpcode.TEXT, WebSocketOpcode.BINARY) : List.of(WebSocketOpcode.TEXT, WebSocketOpcode.TEXT, WebSocketOpcode.TEXT, WebSocketOpcode.BINARY), types);
                    assertArrayEquals(new byte[] { (byte) 0xe4, (byte) 0xbd, (byte) 0xa0, 0, (byte) 255 }, bytes.toByteArray());
                    assertFalse(src.hasMore());
                    assertFalse(dst.hasMore());
                }
            }
            handler.onClose(null);
            src.clearAndRelease();
            dst.clearAndRelease();
            for (ByteBuf payload : payloads)
                assertEquals(1, payload.refCnt(), "only the test reference may remain");
            assertTrue(src.offerMessage(WebSocketUtils.textFrame(true, false, null, ByteBuf.wrap("new".getBytes(StandardCharsets.US_ASCII)))));
            handler.onMessage(null, src, dst);
            WebSocketMessage restarted = dst.takeMessage();
            assertNotNull(restarted);
            try {
                assertEquals("new", restarted.content().getString(0, 3, StandardCharsets.US_ASCII));
            } finally {
                restarted.release();
            }
        } finally {
            handler.onClose(null);
            src.clearAndRelease();
            dst.clearAndRelease();
            // Negative runs can orphan the transferred payload; the test retains an independent reference.
            for (ByteBuf payload : payloads) {
                while (payload.refCnt() > 1)
                    payload.release();
                payload.release();
            }
        }
    }

    private static final class Output extends ProtoQueue<WebSocketMessage> {
        private boolean reject;
        private boolean throwing;

        private Output() {
            super(1);
        }

        @Override
        public boolean offerMessage(WebSocketMessage msg) {
            if (this.throwing) {
                this.throwing = false;
                throw new IllegalStateException("output rejected before ownership transfer");
            }

            if (this.reject) {
                this.reject = false;
                assertTrue(subQueue("reserved").offerMessage(WebSocketUtils.textMessage(ByteBuf.EMPTY)));
            }
            return super.offerMessage(msg);
        }
    }
}
