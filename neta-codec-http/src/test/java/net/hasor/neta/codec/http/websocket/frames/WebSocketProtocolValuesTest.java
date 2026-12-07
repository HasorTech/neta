/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket.frames;
import net.hasor.neta.codec.http.websocket.AbstractWebSocketTest;
import net.hasor.neta.codec.http.websocket.WebSocketOpcode;
import net.hasor.neta.codec.http.websocket.WebSocketVersion;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketProtocolValuesTest extends AbstractWebSocketTest {
    @Test
    public void testVersionCodes() {
        assertEquals(0, WebSocketVersion.V0.code());
        assertEquals(7, WebSocketVersion.V7.code());
        assertEquals(8, WebSocketVersion.V8.code());
        assertEquals(13, WebSocketVersion.V13.code());
    }

    @Test
    public void testVersionOf() {
        assertSame(WebSocketVersion.V0, WebSocketVersion.of("0"));
        assertSame(WebSocketVersion.V7, WebSocketVersion.of("7"));
        assertSame(WebSocketVersion.V8, WebSocketVersion.of("8"));
        assertSame(WebSocketVersion.V13, WebSocketVersion.of("13"));
        assertSame(WebSocketVersion.V0, WebSocketVersion.of(null));
        assertSame(WebSocketVersion.V0, WebSocketVersion.of(""));
        assertNull(WebSocketVersion.of("99"));
    }

    @Test
    public void testVersionIsRfc6455Framing() {
        assertFalse(WebSocketVersion.V0.isRfc6455Framing());
        assertTrue(WebSocketVersion.V7.isRfc6455Framing());
        assertTrue(WebSocketVersion.V8.isRfc6455Framing());
        assertTrue(WebSocketVersion.V13.isRfc6455Framing());
    }

    @Test
    public void testOpcodeValues() {
        assertEquals(0x0, WebSocketOpcode.CONTINUATION.code());
        assertEquals(0x1, WebSocketOpcode.TEXT.code());
        assertEquals(0x2, WebSocketOpcode.BINARY.code());
        assertEquals(0x8, WebSocketOpcode.CLOSE.code());
        assertEquals(0x9, WebSocketOpcode.PING.code());
        assertEquals(0xA, WebSocketOpcode.PONG.code());
    }

    @Test
    public void testOpcodeOfKnown() {
        assertSame(WebSocketOpcode.TEXT, WebSocketOpcode.of(0x1));
        assertSame(WebSocketOpcode.BINARY, WebSocketOpcode.of(0x2));
        assertSame(WebSocketOpcode.CLOSE, WebSocketOpcode.of(0x8));
    }

    @Test
    public void testOpcodeOfUnknown() {
        assertNull(WebSocketOpcode.of(0x3));
    }
}
