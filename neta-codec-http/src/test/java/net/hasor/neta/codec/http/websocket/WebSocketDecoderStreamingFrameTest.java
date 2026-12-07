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

public class WebSocketDecoderStreamingFrameTest extends WebSocketFrameDecoderTestSupport {
    @Test
    public void testFrameDecoderCanStreamSingleLargeFrameAsSyntheticFragmentSequence() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13, 3));
            }, VrtSoConfig.asServer());

            byte[] payload = "ABCDEFG".getBytes(StandardCharsets.UTF_8);
            byte[] rfc6455Frame = buildRfc6455Frame(0x01, true, false, null, payload);
            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(rfc6455Frame));

            assertEquals(3, result.size());
            WebSocketFrame first = (WebSocketFrame) result.get(0);
            WebSocketFrame second = (WebSocketFrame) result.get(1);
            WebSocketFrame third = (WebSocketFrame) result.get(2);
            assertEquals(WebSocketOpcode.TEXT, first.opcode());
            assertFalse(first.isFinalFragment());
            assertFalse(first.isRsv1());
            assertEquals(3, first.payloadLength());
            assertEquals("ABC", text(first));
            assertEquals(WebSocketOpcode.CONTINUATION, second.opcode());
            assertFalse(second.isFinalFragment());
            assertEquals(3, second.payloadLength());
            assertEquals("DEF", text(second));
            assertEquals(WebSocketOpcode.CONTINUATION, third.opcode());
            assertTrue(third.isFinalFragment());
            assertEquals(1, third.payloadLength());
            assertEquals("G", text(third));
        });
    }

    @Test
    public void testFrameDecoderCanStartStreaming64BitPayloadBeforeReceivingFullBody() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                new WebSocketRegistry().attach(ctx).bind(ctx, WebSocketRegistryKey.connectionScope(), MockWebSocketContext.server(WebSocketVersion.V13, "/chat"));
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder());
            }, VrtSoConfig.asServer());

            byte[] headerOnly = new byte[] { (byte) 0x81, (byte) 0xFF, 0x00, 0x00, 0x00, (byte) 0x80, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x03, 0x04 };
            assertTrue(receiveAndIntBound(pipe, httpByteBuf(headerOnly)).isEmpty());

            byte[] partialBody = new byte[] { 0x60, 0x60, 0x60 };
            List<HttpObject> streamed = receiveAndIntBound(pipe, httpByteBuf(partialBody));
            assertEquals(1, streamed.size());
            WebSocketFrame firstChunk = (WebSocketFrame) streamed.get(0);
            assertEquals(WebSocketOpcode.TEXT, firstChunk.opcode());
            assertFalse(firstChunk.isFinalFragment());
            assertEquals(3, firstChunk.payloadLength());
            assertEquals("abc", text(firstChunk));
        });
    }
}
