/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpByteBuf;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketEncoderLegacyFrameTest extends WebSocketFrameEncoderTestSupport {
    @Test
    public void testFrameEncoderNoArgUsesHandshakeContextVersion() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), MockWebSocketContext.client(WebSocketVersion.V0, "/auto"));
                ctx.addLastEncoder("ws-frame", new WebSocketFrameEncoder());
            }, VrtSoConfig.asClient());

            WebSocketFrame frame = WebSocketUtils.textFrame("Hixie");
            List<HttpObject> res = sendAndOutBound(pipe, frame);
            assertEquals(1, res.size());
            assertInstanceOf(HttpByteBuf.class, res.get(0));

            byte[] wire = bytes(((HttpByteBuf) res.get(0)).content());
            assertEquals((byte) 0x00, wire[0]);
            assertEquals((byte) 0xFF, wire[wire.length - 1]);
            assertEquals("Hixie", new String(wire, 1, wire.length - 2, StandardCharsets.UTF_8));
        });
    }

    @Test
    public void testFrameEncoderV0EncodesCloseFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("ws-frame", new WebSocketFrameEncoder(WebSocketVersion.V0));
            }, VrtSoConfig.asClient());

            WebSocketFrame frame = WebSocketUtils.closeFrame(false, null, ByteBuf.EMPTY);
            List<HttpObject> res = sendAndOutBound(pipe, frame);
            assertEquals(1, res.size());
            assertInstanceOf(HttpByteBuf.class, res.get(0));

            byte[] wire = bytes(((HttpByteBuf) res.get(0)).content());
            assertArrayEquals(new byte[] { (byte) 0xFF, 0x00 }, wire);
        });
    }

    @Test
    public void testFrameEncoderV0EncodesBinaryFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("ws-frame", new WebSocketFrameEncoder(WebSocketVersion.V0));
            }, VrtSoConfig.asClient());

            byte[] payload = { 0x01, 0x02, 0x03 };
            WebSocketFrame frame = WebSocketUtils.binaryFrame(payload);
            List<HttpObject> res = sendAndOutBound(pipe, frame);
            assertEquals(1, res.size());
            assertInstanceOf(HttpByteBuf.class, res.get(0));

            byte[] wire = bytes(((HttpByteBuf) res.get(0)).content());
            assertEquals((byte) 0x80, wire[0]);
            assertEquals((byte) 0x03, wire[1]);
            assertEquals(payload[0], wire[2]);
            assertEquals(payload[1], wire[3]);
            assertEquals(payload[2], wire[4]);
            assertFalse(frame.isMasked());
        });
    }
}
