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
import static org.junit.jupiter.api.Assertions.assertEquals;

public class WebSocketEncoderMaskingPolicyTest extends WebSocketFrameEncoderTestSupport {
    @Test
    public void testFrameEncoderRejectsMaskedFrameWithoutMaskKeyAndKeepsNextFrameEncodable() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("ws-frame", new WebSocketFrameEncoder(WebSocketVersion.V13));
            }, VrtSoConfig.asClient());

            reject(pipe, WebSocketFrame.create(WebSocketOpcode.TEXT, true, true, null, ByteBuf.wrap("bad".getBytes(StandardCharsets.UTF_8))));

            List<HttpObject> result = sendAndOutBound(pipe, WebSocketUtils.textFrame("ok"));
            assertEquals(1, result.size());
            byte[] wire = bytes(((HttpByteBuf) result.get(0)).content());
            assertEquals("ok", new String(wire, 2, wire.length - 2, StandardCharsets.UTF_8));
        });
    }

    @Test
    public void testFrameEncoderRejectsUnmaskedClientFrameWhenHandshakeContextIsReady() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), MockWebSocketContext.client(WebSocketVersion.V13, "/chat"));
                ctx.addLastEncoder("ws-frame", new WebSocketFrameEncoder());
            }, VrtSoConfig.asClient());

            reject(pipe, WebSocketUtils.textFrame("bad"));

            WebSocketFrame masked = WebSocketUtils.textFrame(true, true, new byte[] { 0x01, 0x02, 0x03, 0x04 }, ByteBuf.wrap("ok".getBytes(StandardCharsets.UTF_8)));
            List<HttpObject> result = sendAndOutBound(pipe, masked);
            assertEquals(1, result.size());
            byte[] wire = bytes(((HttpByteBuf) result.get(0)).content());
            assertEquals((byte) 0x82, (byte) (wire[1] & 0x82));
        });
    }

    @Test
    public void testFrameEncoderRejectsMaskedServerFrameWhenHandshakeContextIsReady() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), MockWebSocketContext.server(WebSocketVersion.V13, "/chat"));
                ctx.addLastEncoder("ws-frame", new WebSocketFrameEncoder());
            }, VrtSoConfig.asServer());

            WebSocketFrame masked = WebSocketUtils.textFrame(true, true, new byte[] { 0x01, 0x02, 0x03, 0x04 }, ByteBuf.wrap("bad".getBytes(StandardCharsets.UTF_8)));
            reject(pipe, masked);

            List<HttpObject> result = sendAndOutBound(pipe, WebSocketUtils.textFrame("ok"));
            assertEquals(1, result.size());
            byte[] wire = bytes(((HttpByteBuf) result.get(0)).content());
            assertEquals((byte) 0x02, (byte) (wire[1] & 0x82));
        });
    }
}
