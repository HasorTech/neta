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
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketDecoderMaskingPolicyTest extends WebSocketFrameDecoderTestSupport {
    @Test
    public void testFrameDecoderOnProtocolViolationResetsStateAndKeepsNextFrameDecodable() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            byte[] rfc6455Frame1 = buildRfc6455Frame(0x03, true, false, null, "bad".getBytes(StandardCharsets.UTF_8));
            List<HttpObject> broken = receiveAndIntBound(pipe, httpByteBuf(rfc6455Frame1));
            assertTrue(broken.isEmpty());

            byte[] rfc6455Frame2 = buildRfc6455Frame(0x01, true, false, null, "ok".getBytes(StandardCharsets.UTF_8));
            List<HttpObject> recovered = receiveAndIntBound(pipe, httpByteBuf(rfc6455Frame2));
            assertEquals(1, recovered.size());
            assertEquals("ok", text((WebSocketFrame) recovered.get(0)));
        });
    }

    @Test
    public void testFrameDecoderRejectsUnmaskedClientFrameWhenRunningAsServer() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), MockWebSocketContext.server(WebSocketVersion.V13, "/chat"));
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder());
            }, VrtSoConfig.asServer());

            byte[] broken = buildRfc6455Frame(0x01, true, false, null, "bad".getBytes(StandardCharsets.UTF_8));
            assertTrue(receiveAndIntBound(pipe, httpByteBuf(broken)).isEmpty());

            byte[] ok = buildRfc6455Frame(0x01, true, true, new byte[] { 0x01, 0x02, 0x03, 0x04 }, "ok".getBytes(StandardCharsets.UTF_8));
            List<HttpObject> recovered = receiveAndIntBound(pipe, httpByteBuf(ok));
            assertEquals(1, recovered.size());
            assertEquals("ok", text((WebSocketFrame) recovered.get(0)));
        });
    }

    @Test
    public void testFrameDecoderRejectsMaskedServerFrameWhenRunningAsClient() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), MockWebSocketContext.client(WebSocketVersion.V13, "/chat"));
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder());
            }, VrtSoConfig.asClient());

            byte[] broken = buildRfc6455Frame(0x01, true, true, new byte[] { 0x01, 0x02, 0x03, 0x04 }, "bad".getBytes(StandardCharsets.UTF_8));
            assertTrue(receiveAndIntBound(pipe, httpByteBuf(broken)).isEmpty());

            byte[] ok = buildRfc6455Frame(0x01, true, false, null, "ok".getBytes(StandardCharsets.UTF_8));
            List<HttpObject> recovered = receiveAndIntBound(pipe, httpByteBuf(ok));
            assertEquals(1, recovered.size());
            assertEquals("ok", text((WebSocketFrame) recovered.get(0)));
        });
    }

    @Test
    public void testFrameDecoderNoArgUsesHandshakeContextVersion() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), MockWebSocketContext.server(WebSocketVersion.V0, "/auto"));
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder());
            }, VrtSoConfig.asServer());

            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(buildHixieTextFrame("Hixie")));
            WebSocketFrame frame = (WebSocketFrame) result.get(0);

            assertEquals(1, result.size());
            assertEquals(WebSocketOpcode.TEXT, frame.opcode());
            assertTrue(frame.isFinalFragment());
            assertFalse(frame.isMasked());
            assertEquals("Hixie", text(frame));
        });
    }
}
