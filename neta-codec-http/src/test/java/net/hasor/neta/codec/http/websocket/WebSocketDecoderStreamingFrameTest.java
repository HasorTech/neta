/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketDecoderStreamingFrameTest extends WebSocketFrameDecoderTestSupport {
    @Test
    public void streamedFrameKeepsItsHeaderAndMaskUntilTheNextWireFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13, 3));
            }, VrtSoConfig.asServer());

            byte[] key = { 1, 2, 3, 4 };
            byte[] nextKey = { 5, 6, 7, 8 };
            byte[] frame = buildRfc6455Frame(1, true, true, key, "ABCDE".getBytes(StandardCharsets.US_ASCII));
            frame[0] |= 0x50; // RSV1 和 RSV3 只属于首片。
            byte[] next = buildRfc6455Frame(2, true, true, nextKey, new byte[] { 9 });
            List<WebSocketFrame> result = new ArrayList<>();
            try {
                result.addAll(receiveAndIntBound(pipe, httpByteBuf(Arrays.copyOf(frame, 8))));
                assertEquals(1, result.size());

                // 后一次输入同时包含剩余载荷和下一帧，前一帧仍由下游持有。
                byte[] tail = concat(Arrays.copyOfRange(frame, 8, frame.length), next);
                result.addAll(receiveAndIntBound(pipe, httpByteBuf(tail)));
                assertEquals(3, result.size());

                WebSocketFrame first = result.get(0);
                assertEquals(WebSocketOpcode.TEXT, first.opcode());
                assertFalse(first.isFinalFragment());
                assertTrue(first.isRsv1());
                assertFalse(first.isRsv2());
                assertTrue(first.isRsv3());
                assertArrayEquals(key, first.maskingKey());
                assertArrayEquals(new byte[] { 65, 66 }, first.content().asByteArray());

                WebSocketFrame last = result.get(1);
                assertEquals(WebSocketOpcode.CONTINUATION, last.opcode());
                assertTrue(last.isFinalFragment());
                assertFalse(last.isRsv1() || last.isRsv2() || last.isRsv3());
                assertArrayEquals(key, last.maskingKey());
                assertArrayEquals(new byte[] { 67, 68, 69 }, last.content().asByteArray());

                WebSocketFrame following = result.get(2);
                assertEquals(WebSocketOpcode.BINARY, following.opcode());
                assertArrayEquals(nextKey, following.maskingKey());
                assertArrayEquals(new byte[] { 9 }, following.content().asByteArray());
            } finally {
                free(result);
            }
        });
    }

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
