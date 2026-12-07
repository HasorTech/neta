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

public class WebSocketEncoderControlFrameRulesTest extends WebSocketFrameEncoderTestSupport {
    @Test
    public void testFrameEncoderRejectsFragmentedControlFrameAndKeepsNextFrameEncodable() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("ws-frame", new WebSocketFrameEncoder(WebSocketVersion.V13));
            }, VrtSoConfig.asClient());

            reject(pipe, WebSocketFrame.create(WebSocketOpcode.PING, false, false, null, ByteBuf.EMPTY));

            List<HttpObject> recovered = sendAndOutBound(pipe, WebSocketUtils.pingFrame());
            assertEquals(1, recovered.size());
            byte[] wire = bytes(((HttpByteBuf) recovered.get(0)).content());
            assertEquals((byte) 0x89, wire[0]);
            assertEquals((byte) 0x00, wire[1]);
        });
    }

    @Test
    public void testFrameEncoderRejectsInvalidClosePayloadAndKeepsNextFrameEncodable() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("ws-frame", new WebSocketFrameEncoder(WebSocketVersion.V13));
            }, VrtSoConfig.asClient());

            reject(pipe, WebSocketUtils.closeFrame(false, null, ByteBuf.wrap(new byte[] { 0x01 })));

            List<HttpObject> recovered = sendAndOutBound(pipe, WebSocketUtils.pingFrame());
            assertEquals(1, recovered.size());
            byte[] wire = bytes(((HttpByteBuf) recovered.get(0)).content());
            assertEquals((byte) 0x89, wire[0]);
            assertEquals((byte) 0x00, wire[1]);
        });
    }

    @Test
    public void testFrameEncoderAllowsClientMandatoryExtensionCloseCodeWhenHandshakeContextIsReady() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), MockWebSocketContext.client(WebSocketVersion.V13, "/chat"));
                ctx.addLastEncoder("ws-frame", new WebSocketFrameEncoder());
            }, VrtSoConfig.asClient());

            byte[] payload = new byte[] { (byte) ((WebSocketCode.MANDATORY_EXTENSION >> 8) & 0xFF), (byte) (WebSocketCode.MANDATORY_EXTENSION & 0xFF) };
            WebSocketFrame close = WebSocketUtils.closeFrame(true, new byte[] { 0x01, 0x02, 0x03, 0x04 }, ByteBuf.wrap(payload));
            List<HttpObject> result = sendAndOutBound(pipe, close);

            assertEquals(1, result.size());
            byte[] wire = bytes(((HttpByteBuf) result.get(0)).content());
            assertEquals((byte) 0x88, wire[0]);
            assertEquals((byte) 0x82, wire[1]);
        });
    }

    @Test
    public void testFrameEncoderRejectsServerMandatoryExtensionCloseCodeWhenHandshakeContextIsReady() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), MockWebSocketContext.server(WebSocketVersion.V13, "/chat"));
                ctx.addLastEncoder("ws-frame", new WebSocketFrameEncoder());
            }, VrtSoConfig.asServer());

            byte[] payload = new byte[] { (byte) ((WebSocketCode.MANDATORY_EXTENSION >> 8) & 0xFF), (byte) (WebSocketCode.MANDATORY_EXTENSION & 0xFF) };
            reject(pipe, WebSocketUtils.closeFrame(false, null, ByteBuf.wrap(payload)));

            List<HttpObject> recovered = sendAndOutBound(pipe, WebSocketUtils.textFrame("ok"));
            assertEquals(1, recovered.size());
            byte[] wire = bytes(((HttpByteBuf) recovered.get(0)).content());
            assertEquals("ok", new String(wire, 2, wire.length - 2, StandardCharsets.UTF_8));
        });
    }
}
