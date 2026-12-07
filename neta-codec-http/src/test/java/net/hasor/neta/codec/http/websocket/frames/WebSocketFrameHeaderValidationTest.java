/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.frames;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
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

@ParameterizedClass(name = "header={0},masked={1},split={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class WebSocketFrameHeaderValidationTest extends AbstractWebSocketTest {
    public static List<byte[]> invalidHeaders() {
        List<byte[]> headers = new ArrayList<>();
        headers.add(new byte[] { (byte) 130, 126, 0, 125 });
        headers.add(new byte[] { (byte) 130, 127, 0, 0, 0, 0, 0, 0, 0, 0 });
        headers.add(new byte[] { (byte) 130, 127, 0, 0, 0, 0, 0, 0, (byte) 255, (byte) 255 });
        for (int opcode : new int[] { 8, 9, 10 }) {
            headers.add(new byte[] { (byte) opcode, 0 });
            headers.add(new byte[] { (byte) (128 | opcode), 126 });
            headers.add(new byte[] { (byte) (128 | opcode), 127 });
        }
        headers.add(new byte[] { (byte) 136, 1 });
        return headers;
    }

    public static Collection<Object[]> modes() {
        List<Object[]> modes = new ArrayList<>();
        int headerCount = invalidHeaders().size();

        for (int header = 0; header < headerCount; header++)
            for (boolean masked : new boolean[] { false, true })
                for (boolean split : new boolean[] { false, true })
                    modes.add(new Object[] { header, masked, split });

        return modes;
    }

    private final int     header;
    private final boolean masked;
    private final boolean split;

    public WebSocketFrameHeaderValidationTest(int header, boolean masked, boolean split) {
        this.header = header;
        this.masked = masked;
        this.split = split;
    }

    @Test
    public void nettyRejectsTheSameHeaderWithoutPayload() {
        io.netty.channel.embedded.EmbeddedChannel peer = new io.netty.channel.embedded.EmbeddedChannel(new io.netty.handler.codec.http.websocketx.WebSocket13FrameDecoder(this.masked, false, 65536));

        byte[] bytes = invalidHeaders().get(this.header).clone();
        if (this.masked) {
            bytes[1] |= (byte) 128;
        }
        try {
            try {
                for (int offset = 0; offset < bytes.length; ) {
                    int end = this.split ? offset + 1 : bytes.length;
                    peer.writeInbound(io.netty.buffer.Unpooled.wrappedBuffer(Arrays.copyOfRange(bytes, offset, end)));
                    offset = end;
                }
                fail("Netty must reject the same malformed header");
            } catch (io.netty.handler.codec.http.websocketx.CorruptedWebSocketFrameException expected) {
                assertEquals(WebSocketCode.PROTOCOL_ERROR, expected.closeStatus().code());
            }
        } finally {
            peer.finishAndReleaseAll();
        }
    }

    @Test
    public void malformedHeaderFailsBeforeMaskOrPayloadArrival() throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> context[0] = ctx, VrtSoConfig.asServer());
            for (WebSocketVersion version : new WebSocketVersion[] { WebSocketVersion.V7, WebSocketVersion.V8, WebSocketVersion.V13 }) {
                long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                byte[] bytes = invalidHeaders().get(this.header).clone();
                if (this.masked) {
                    bytes[1] |= (byte) 128;
                }

                WebSocketFrameDecoder decoder = new WebSocketFrameDecoder(version);
                ProtoQueue<HttpObject> src = new ProtoQueue<>(1);
                ProtoQueue<WebSocketFrame> dst = new ProtoQueue<>(1);

                try {
                    try {
                        for (int offset = 0; offset < bytes.length; ) {
                            int end = this.split ? offset + 1 : bytes.length;
                            src.offerMessage(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(Arrays.copyOfRange(bytes, offset, end)), 0));
                            decoder.onMessage(context[0], src, dst);
                            offset = end;
                        }
                        fail("malformed header must fail without awaiting mask or payload: " + version);
                    } catch (WebSocketProtocolViolationException expected) {
                        assertEquals(WebSocketCode.PROTOCOL_ERROR, expected.closeStatusCode());
                        assertFalse(dst.hasMore());
                    }
                } finally {
                    decoder.onClose(context[0]);
                    src.clearAndRelease();
                    dst.clearAndRelease();
                    assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                }
            }
        });
    }
}
