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
import net.hasor.neta.codec.http.HttpByteBuf;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketDecoderFrameParsingTest extends WebSocketFrameDecoderTestSupport {
    @Test
    public void testFrameDecoderNoArgFallsBackToV13ForRfc6455TextFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder());
            }, VrtSoConfig.asServer());

            byte[] rfc6455Frame = buildRfc6455Frame(0x01, true, false, null, "Hello".getBytes(StandardCharsets.UTF_8));
            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(rfc6455Frame));
            WebSocketFrame frame = (WebSocketFrame) result.get(0);

            assertEquals(1, result.size());
            assertEquals(WebSocketOpcode.TEXT, frame.opcode());
            assertTrue(frame.isFinalFragment());
            assertFalse(frame.isRsv1());
            assertFalse(frame.isRsv2());
            assertFalse(frame.isRsv3());
            assertFalse(frame.isMasked());
            assertNull(frame.maskingKey());
            assertEquals("Hello", text(frame));
        });
    }

    @Test
    public void testFrameDecoderUnmasksMaskedTextFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            byte[] maskKey = { 0x37, (byte) 0xFA, 0x21, 0x3D };
            byte[] rfc6455Frame = buildRfc6455Frame(0x01, true, true, maskKey, "Masked".getBytes(StandardCharsets.UTF_8));
            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(rfc6455Frame));
            WebSocketFrame frame = (WebSocketFrame) result.get(0);

            assertEquals(1, result.size());
            assertEquals(WebSocketOpcode.TEXT, frame.opcode());
            assertTrue(frame.isMasked());
            assertArrayEquals(maskKey, frame.maskingKey());
            assertEquals("Masked", text(frame));
        });
    }

    @Test
    public void testFrameDecoderDoesNotConsumePartialFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            byte[] rfc6455Frame = buildRfc6455Frame(0x01, true, false, null, "Hello".getBytes(StandardCharsets.UTF_8));
            byte[] firstHalf = new byte[3];
            byte[] secondHalf = new byte[rfc6455Frame.length - firstHalf.length];
            System.arraycopy(rfc6455Frame, 0, firstHalf, 0, firstHalf.length);
            System.arraycopy(rfc6455Frame, firstHalf.length, secondHalf, 0, secondHalf.length);

            assertTrue(receiveAndIntBound(pipe, httpByteBuf(firstHalf)).isEmpty());

            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(secondHalf));
            assertEquals(1, result.size());
            assertEquals("Hello", text((WebSocketFrame) result.get(0)));
        });
    }

    @Test
    public void testFrameDecoderCumulationDecodesMaskedFrameSplitAcrossThreeInputs() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            byte[] wire = buildRfc6455Frame(0x01, true, true, new byte[] { 0x11, 0x22, 0x33, 0x44 }, "three-parts".getBytes(StandardCharsets.UTF_8));
            int firstEnd = wire.length / 3;
            int secondEnd = firstEnd * 2;
            byte[] first = java.util.Arrays.copyOfRange(wire, 0, firstEnd);
            byte[] second = java.util.Arrays.copyOfRange(wire, firstEnd, secondEnd);
            byte[] third = java.util.Arrays.copyOfRange(wire, secondEnd, wire.length);

            assertTrue(receiveAndIntBound(pipe, httpByteBuf(first)).isEmpty());
            assertTrue(receiveAndIntBound(pipe, httpByteBuf(second)).isEmpty());
            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(third));

            assertEquals(1, result.size());
            assertEquals("three-parts", text((WebSocketFrame) result.get(0)));
        });
    }

    @Test
    public void testFrameDecoderParsesExtended16BitPayloadLength() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            byte[] payload = new byte[130];

            for (int i = 0; i < payload.length; i++) {
                payload[i] = (byte) ('a' + (i % 26));
            }

            byte[] rfc6455Frame = buildRfc6455Frame(0x02, true, false, null, payload);
            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(rfc6455Frame));

            try {
                WebSocketFrame frame = (WebSocketFrame) result.get(0);

                assertEquals(1, result.size());
                assertEquals(WebSocketOpcode.BINARY, frame.opcode());
                assertEquals(payload.length, frame.content().readableBytes());
                byte[] actual = new byte[payload.length];
                frame.content().getBytes(0, actual, 0, actual.length);
                assertArrayEquals(payload, actual);
            } finally {
                free(result);
            }
        });
    }

    @Test
    public void testFrameDecoderParsesPingFrame() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            byte[] rfc6455Frame = buildRfc6455Frame(0x09, true, false, null, new byte[0]);
            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(rfc6455Frame));
            WebSocketFrame frame = (WebSocketFrame) result.get(0);

            assertEquals(1, result.size());
            assertEquals(WebSocketOpcode.PING, frame.opcode());
            assertEquals(0, frame.content().readableBytes());
        });
    }

    @Test
    public void testFrameDecoderParsesMultipleFramesFromSingleBuffer() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            byte[] first = buildRfc6455Frame(0x01, true, false, null, "First".getBytes(StandardCharsets.UTF_8));
            byte[] second = buildRfc6455Frame(0x01, true, false, null, "Second".getBytes(StandardCharsets.UTF_8));
            byte[] combined = new byte[first.length + second.length];
            System.arraycopy(first, 0, combined, 0, first.length);
            System.arraycopy(second, 0, combined, first.length, second.length);

            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(combined));
            assertEquals(2, result.size());
            assertEquals("First", text((WebSocketFrame) result.get(0)));
            assertEquals("Second", text((WebSocketFrame) result.get(1)));
        });
    }

    @Test
    public void testFrameDecoderParsesMultipleMaskedFramesFromSingleBuffer() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            byte[] maskKey = new byte[] { 0x11, 0x22, 0x33, 0x44 };
            byte[] first = buildRfc6455Frame(0x01, true, true, maskKey, "First".getBytes(StandardCharsets.UTF_8));
            byte[] second = buildRfc6455Frame(0x01, true, true, maskKey, "Second".getBytes(StandardCharsets.UTF_8));
            byte[] combined = new byte[first.length + second.length];
            System.arraycopy(first, 0, combined, 0, first.length);
            System.arraycopy(second, 0, combined, first.length, second.length);

            List<HttpObject> result = receiveAndIntBound(pipe, httpByteBuf(combined));
            assertEquals(2, result.size());
            assertEquals("First", text((WebSocketFrame) result.get(0)));
            assertEquals("Second", text((WebSocketFrame) result.get(1)));
        });
    }

    @Test
    public void testFrameDecoderDecodesFourCompleteMaskedInputObjectsInOnePipelineCall() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("ws-frame", new WebSocketFrameDecoder(WebSocketVersion.V13));
            }, VrtSoConfig.asServer());

            HttpByteBuf[] inputs = new HttpByteBuf[4];

            for (int i = 0; i < inputs.length; i++) {
                byte[] wire = buildRfc6455Frame(0x01, true, true, new byte[] { 0x11, 0x22, 0x33, 0x44 }, ("frame-" + i).getBytes(StandardCharsets.UTF_8));
                inputs[i] = httpByteBuf(wire);
            }

            List<HttpObject> result = receiveAndIntBound(pipe, (Object[]) inputs);

            assertEquals(4, result.size());
            for (int i = 0; i < result.size(); i++) {
                assertNull(inputs[i].content());
                assertEquals("frame-" + i, text((WebSocketFrame) result.get(i)));
            }
        });
    }
}
