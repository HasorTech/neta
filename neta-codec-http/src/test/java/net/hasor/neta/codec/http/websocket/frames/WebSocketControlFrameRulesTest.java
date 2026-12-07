/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket.frames;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

public class WebSocketControlFrameRulesTest extends AbstractWebSocketTest {
    @Test
    public void testValidateControlFrameRejectsFragmentedPing() {
        try {
            WebSocketUtils.validateControlFrame(WebSocketFrame.create(WebSocketOpcode.PING, false, false, null, ByteBuf.EMPTY));
            fail("expected protocol violation");
        } catch (WebSocketProtocolViolationException e) {
            assertEquals(WebSocketCode.PROTOCOL_ERROR, e.closeStatusCode());
        }
    }

    @Test
    public void testValidateControlFrameRejectsInvalidClosePayload() {
        try {
            WebSocketUtils.validateControlFrame(WebSocketUtils.closeFrame(false, null, ByteBuf.wrap(new byte[] { 0x01 })));
            fail("expected protocol violation");
        } catch (WebSocketProtocolViolationException e) {
            assertEquals(WebSocketCode.PROTOCOL_ERROR, e.closeStatusCode());
        }
    }

    @Test
    public void testValidateControlFrameAllowsClientMandatoryExtensionCode() {
        byte[] payload = new byte[] { (byte) ((WebSocketCode.MANDATORY_EXTENSION >> 8) & 0xFF), (byte) (WebSocketCode.MANDATORY_EXTENSION & 0xFF) };
        WebSocketUtils.validateControlFrame(WebSocketUtils.closeFrame(true, null, ByteBuf.wrap(payload)), true);
    }

    @Test
    public void testValidateControlFrameRejectsServerMandatoryExtensionCode() {
        byte[] payload = new byte[] { (byte) ((WebSocketCode.MANDATORY_EXTENSION >> 8) & 0xFF), (byte) (WebSocketCode.MANDATORY_EXTENSION & 0xFF) };
        try {
            WebSocketUtils.validateControlFrame(WebSocketUtils.closeFrame(true, null, ByteBuf.wrap(payload)), false);
            fail("expected protocol violation");
        } catch (WebSocketProtocolViolationException e) {
            assertEquals(WebSocketCode.PROTOCOL_ERROR, e.closeStatusCode());
        }
    }
}
