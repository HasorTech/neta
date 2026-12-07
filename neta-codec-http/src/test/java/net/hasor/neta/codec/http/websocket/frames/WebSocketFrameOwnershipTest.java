/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket.frames;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.codec.http.websocket.AbstractWebSocketTest;
import net.hasor.neta.codec.http.websocket.WebSocketFrame;
import net.hasor.neta.codec.http.websocket.WebSocketOpcode;
import net.hasor.neta.codec.http.websocket.WebSocketUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketFrameOwnershipTest extends AbstractWebSocketTest {
    private static String readContent(WebSocketFrame frame) {
        ByteBuf content = frame.content();
        return content.readString(content.readableBytes(), StandardCharsets.UTF_8);
    }

    @Test
    public void testTextFrame() {
        WebSocketFrame frame = WebSocketUtils.textFrame("Hello");
        assertEquals(WebSocketOpcode.TEXT, frame.opcode());
        assertTrue(frame.isFinalFragment());
        assertFalse(frame.isRsv1());
        assertFalse(frame.isRsv2());
        assertFalse(frame.isRsv3());
        assertFalse(frame.isMasked());
        assertNull(frame.maskingKey());
        assertEquals("Hello", readContent(frame));
    }

    @Test
    public void testBinaryFrame() {
        byte[] data = { 1, 2, 3 };
        WebSocketFrame frame = WebSocketUtils.binaryFrame(data);
        assertEquals(WebSocketOpcode.BINARY, frame.opcode());
        assertTrue(frame.isFinalFragment());
        assertEquals(3, frame.content().readableBytes());
    }

    @Test
    public void testPingFrame() {
        WebSocketFrame frame = WebSocketUtils.pingFrame();
        assertEquals(WebSocketOpcode.PING, frame.opcode());
        assertEquals(0, frame.content().readableBytes());
        frame.release();
    }

    @Test
    public void testPongFrame() {
        WebSocketFrame frame = WebSocketUtils.pongFrame();
        assertEquals(WebSocketOpcode.PONG, frame.opcode());
        assertEquals(0, frame.content().readableBytes());
        frame.release();
    }

    @Test
    public void testCloseFrame() {
        WebSocketFrame frame = WebSocketUtils.closeFrame(1000, "Normal");
        assertEquals(WebSocketOpcode.CLOSE, frame.opcode());
        ByteBuf content = frame.content();
        assertTrue(content.readableBytes() >= 2);
        int status = ((content.getByte(content.readerIndex()) & 0xFF) << 8) | (content.getByte(content.readerIndex() + 1) & 0xFF);
        assertEquals(1000, status);
    }

    @Test
    public void testTextFrameNullContent() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            WebSocketUtils.textFrame(true, false, null, null);
        });
    }

    @Test
    public void testBinaryFrameNullContent() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            WebSocketUtils.binaryFrame(true, false, null, null);
        });
    }

    @Test
    public void testFrameTransfersContentOwnership() {
        ByteBuf payload = ByteBufAllocator.DEFAULT.buffer(16, Integer.MAX_VALUE);
        payload.writeString("owned", StandardCharsets.UTF_8);
        payload.markWriter();

        WebSocketFrame frame = WebSocketUtils.textFrame(true, false, null, payload);
        assertSame(payload, frame.content());
        assertEquals("owned", readContent(frame));

        frame.release();

        assertTrue(payload.isFree());
        assertNull(frame.content());
    }

    @Test
    public void testFrameTransferContentDetachesReleaseResponsibility() {
        ByteBuf payload = ByteBufAllocator.DEFAULT.buffer(16, Integer.MAX_VALUE);
        payload.writeString("owned", StandardCharsets.UTF_8);
        payload.markWriter();

        WebSocketFrame frame = WebSocketUtils.textFrame(true, false, null, payload);
        ByteBuf transferred = frame.transferContent();

        assertSame(payload, transferred);
        assertNull(frame.content());

        frame.release();
        assertFalse(payload.isFree());

        transferred.release();
        assertTrue(payload.isFree());
    }

    @Test
    public void testFrameReleaseIsIdempotent() {
        WebSocketFrame frame = WebSocketUtils.textFrame("safe-release");
        frame.release();
        frame.release();
        assertNull(frame.content());
    }
}
