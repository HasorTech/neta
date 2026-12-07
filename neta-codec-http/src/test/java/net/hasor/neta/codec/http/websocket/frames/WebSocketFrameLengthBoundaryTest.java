/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.frames;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.websocketx.WebSocket13FrameDecoder;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.DefaultHttpByteBuf;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "opcode={0},length={1},masked={2},split={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class WebSocketFrameLengthBoundaryTest extends AbstractWebSocketTest {
    public static Collection<Object[]> modes() {
        List<Object[]> result = new ArrayList<>();
        for (int opcode : new int[] { 2, 8, 9, 10 }) {
            int[] sizes = opcode == 2 ? new int[] { 0, 1, 125, 126, 65535, 65536 } : opcode == 8 ? new int[] { 0, 2 } : new int[] { 0, 125 };
            for (int length : sizes)
                for (boolean masked : new boolean[] { false, true })
                    for (boolean split : new boolean[] { false, true })
                        result.add(new Object[] { opcode, length, masked, split });
        }

        return result;
    }

    private final int     opcode;
    private final int     length;
    private final boolean masked;
    private final boolean split;

    public WebSocketFrameLengthBoundaryTest(int opcode, int length, boolean masked, boolean split) {
        this.opcode = opcode;
        this.length = length;
        this.masked = masked;
        this.split = split;
    }

    @Test
    public void netaAndNettyAcceptCanonicalBoundaryFrames() throws Throwable {
        autoCloseNeta(neta -> {
            long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> context[0] = ctx, VrtSoConfig.asServer());

            byte[] payload = new byte[this.length];
            for (int index = 0; index < payload.length; index++)
                payload[index] = (byte) index;
            if (this.opcode == 8 && payload.length == 2) {
                payload[0] = 3;
                payload[1] = (byte) 232;
            }
            byte[] wire = buildRfc6455Frame(this.opcode, true, this.masked, new byte[] { 1, 2, 3, 4 }, payload);
            int headerLength = wire.length - payload.length;

            WebSocketFrameDecoder decoder = new WebSocketFrameDecoder(WebSocketVersion.V13);
            EmbeddedChannel peer = new EmbeddedChannel(new WebSocket13FrameDecoder(this.masked, false, 65536));
            ProtoQueue<HttpObject> src = new ProtoQueue<>(1);
            ProtoQueue<WebSocketFrame> dst = new ProtoQueue<>(1);

            try {
                for (int offset = 0; offset < wire.length; ) {
                    int end = this.split && offset < headerLength ? offset + 1 : wire.length;
                    byte[] part = Arrays.copyOfRange(wire, offset, end);
                    src.offerMessage(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(part), 0));
                    decoder.onMessage(context[0], src, dst);
                    peer.writeInbound(io.netty.buffer.Unpooled.wrappedBuffer(part));
                    offset = end;
                }
                WebSocketFrame actual = dst.takeMessage();
                io.netty.handler.codec.http.websocketx.WebSocketFrame expected = peer.readInbound();

                try {
                    assertNotNull(actual);
                    assertNotNull(expected);
                    assertEquals(WebSocketOpcode.of(this.opcode), actual.opcode());
                    assertEquals(this.length, actual.content().readableBytes());
                    byte[] netaBytes = new byte[this.length];
                    actual.content().getBytes(0, netaBytes);
                    byte[] nettyBytes = new byte[this.length];
                    expected.content().getBytes(expected.content().readerIndex(), nettyBytes);

                    assertArrayEquals(payload, netaBytes);
                    assertArrayEquals(nettyBytes, netaBytes);
                } finally {
                    if (actual != null) {
                        actual.release();
                    }
                    if (expected != null) {
                        expected.release();
                    }
                }

                assertFalse(dst.hasMore());
                assertNull(peer.readInbound());
            } finally {
                decoder.onClose(context[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                peer.finishAndReleaseAll();
                assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            }
        });
    }
}
