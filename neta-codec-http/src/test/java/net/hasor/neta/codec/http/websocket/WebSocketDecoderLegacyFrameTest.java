/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.util.List;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class WebSocketDecoderLegacyFrameTest extends WebSocketFrameDecoderTestSupport {
    @Test
    public void testFrameDecoderV0ParsesCloseFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V0));
            }, VrtSoConfig.asServer());

            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(new byte[] { (byte) 0xFF, 0x00 }));
            WebSocketFrame frame = (WebSocketFrame) result.get(0);

            assertEquals(1, result.size());
            assertEquals(WebSocketOpcode.CLOSE, frame.opcode());
            assertEquals(0, frame.content().readableBytes());
        });
    }

    @Test
    public void testFrameDecoderV0ParsesBinaryFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V0));
            }, VrtSoConfig.asServer());

            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(new byte[] { (byte) 0x80, 0x03, 0x01, 0x02, 0x03 }));

            try {
                WebSocketFrame frame = (WebSocketFrame) result.get(0);

                assertEquals(1, result.size());
                assertEquals(WebSocketOpcode.BINARY, frame.opcode());
                assertEquals(3, frame.content().readableBytes());
            } finally {
                free(result);
            }
        });
    }

    @Test
    public void testFrameDecoderV0ParsesEmptyTextFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V0));
            }, VrtSoConfig.asServer());

            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(new byte[] { 0x00, (byte) 0xFF }));
            WebSocketFrame frame = (WebSocketFrame) result.get(0);

            assertEquals(1, result.size());
            assertEquals(WebSocketOpcode.TEXT, frame.opcode());
            assertEquals(0, frame.content().readableBytes());
        });
    }

    @Test
    public void testFrameDecoderV0ParsesMultipleTextFrames() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V0));
            }, VrtSoConfig.asServer());

            byte[] raw = new byte[] { 0x00, 'A', (byte) 0xFF, 0x00, 'B', (byte) 0xFF };
            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(raw));

            assertEquals(2, result.size());
            assertEquals("A", text((WebSocketFrame) result.get(0)));
            assertEquals("B", text((WebSocketFrame) result.get(1)));
        });
    }
}
