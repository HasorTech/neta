/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ExecutionException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2FrameEncoderTest extends AbstractHttp2Test {
    @Test
    public void testEncoderSerializesDataFrameHeaderAndPayload() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("h2-frame-encoder", new Http2FrameEncoder());
            }, VrtSoConfig.asClient());

            List<ByteBuf> outbound = sendAndOutBound(pipe, Http2Frame.data(3, Http2Flags.END_STREAM, "Wiki".getBytes(StandardCharsets.US_ASCII)));
            assertEquals(1, outbound.size());
            assertArrayEquals(frame(4, Http2FrameType.DATA, Http2Flags.END_STREAM, 3, "Wiki".getBytes(StandardCharsets.US_ASCII)), bytes(outbound.toArray(new ByteBuf[0])));
        });
    }

    @Test
    public void testEncoderWritesPrefaceWithoutFrameHeader() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("h2-frame-encoder", new Http2FrameEncoder());
            }, VrtSoConfig.asClient());

            List<ByteBuf> outbound = sendAndOutBound(pipe, new Http2Frame(Http2FrameType.PREFACE, Http2Flags.NONE, 0, CLIENT_PREFACE));
            assertEquals(1, outbound.size());
            assertEquals("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n", text(outbound));
        });
    }

    @Test
    public void testEncoderUsesPayloadSlice() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("h2-frame-encoder", new Http2FrameEncoder());
            }, VrtSoConfig.asClient());

            byte[] payload = "012345".getBytes(StandardCharsets.US_ASCII);
            List<ByteBuf> outbound = sendAndOutBound(pipe, new Http2Frame(Http2FrameType.DATA, Http2Flags.NONE, 1, payload, 1, 3));
            assertEquals(1, outbound.size());
            assertArrayEquals(frame(3, Http2FrameType.DATA, Http2Flags.NONE, 1, "123".getBytes(StandardCharsets.US_ASCII)), bytes(outbound.toArray(new ByteBuf[0])));
        });
    }

    @Test
    public void standardFramesOnlyWriteTheirDefinedFlagBits() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("h2-frame-encoder", new Http2FrameEncoder()), VrtSoConfig.asClient());
            int[] flagsByType = { 0x09, 0x2d, 0, 0, 1, 0x0c, 1, 0, 0, 4 };
            byte[][] payloads = { { 0 }, new byte[6], new byte[5], new byte[4], new byte[0], { 0, 0, 0, 0, 2 }, new byte[8], new byte[8], { 0, 0, 0, 1 }, new byte[0] };
            for (int type = 0; type < flagsByType.length; type++) {
                int streamId = switch (type) {
                    case Http2FrameType.SETTINGS, Http2FrameType.PING, Http2FrameType.GOAWAY -> 0;
                    case Http2FrameType.PUSH_PROMISE -> 0x12345679;
                    default -> 0x12345678;
                };
                List<ByteBuf> outbound = sendAndOutBound(pipe, new Http2Frame(type, 0xff, streamId, payloads[type]));
                try {
                    ByteBuf encoded = outbound.get(0);
                    assertEquals(type, encoded.getUInt8(3));
                    assertEquals(flagsByType[type], encoded.getUInt8(4), Http2FrameType.name(type));
                    assertEquals(streamId >>> 24, encoded.getUInt8(5), "stream ID's reserved high bit must be clear");
                } finally {
                    free(outbound);
                }
            }
        });
    }

    @Test
    public void extensionFrameKeepsItsOwnFlagBits() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("h2-frame-encoder", new Http2FrameEncoder()), VrtSoConfig.asClient());
            List<ByteBuf> outbound = sendAndOutBound(pipe, new Http2Frame(0xfe, 0x82, 0));
            try {
                assertEquals(0x82, outbound.get(0).getUInt8(4));
            } finally {
                free(outbound);
            }
        });
    }

    @Test
    public void testEncoderRejectsOutOfRangeStreamIdentifier() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("h2-frame-encoder", new Http2FrameEncoder());
            }, VrtSoConfig.asClient());

            ExecutionException failure = assertThrows(ExecutionException.class, () -> pipe.channel().sendData(new Http2Frame(Http2FrameType.HEADERS, Http2Flags.END_HEADERS, 0x92345678L)).get());
            List<Throwable> outboundErrors = drainQueue(pipe.channelOutboundErrors());
            assertTrue(pipe.channelOutbound().isEmpty());
            assertEquals(1, outboundErrors.size());
            assertInstanceOf(IllegalArgumentException.class, outboundErrors.get(0));
            assertSame(outboundErrors.get(0), failure.getCause());
            assertTrue(outboundErrors.get(0).getMessage().contains("31-bit range"));
        });
    }

}
