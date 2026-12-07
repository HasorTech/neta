/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.frames;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoInputCloseException;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.DefaultHttpByteBuf;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.InputEndTestSupport;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "version={0},masked={1},chunk={2},binary={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class WebSocketFrameInputBackpressureTest extends AbstractWebSocketTest {
    private final InputEndTestSupport eofDriver = new InputEndTestSupport();

    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { WebSocketVersion.V13, false, Integer.MAX_VALUE, false }, new Object[] { WebSocketVersion.V13, true, Integer.MAX_VALUE, false }, new Object[] { WebSocketVersion.V13, true, 1, false }, new Object[] { WebSocketVersion.V0, false, Integer.MAX_VALUE, false }, new Object[] { WebSocketVersion.V0, false, Integer.MAX_VALUE, true });
    }

    private final WebSocketVersion version;
    private final boolean          masked;
    private final int              chunk;
    private final boolean          binary;

    public WebSocketFrameInputBackpressureTest(WebSocketVersion version, boolean masked, int chunk, boolean binary) {
        this.version = version;
        this.masked = masked;
        this.chunk = chunk;
        this.binary = binary;
    }

    @Test
    public void fullOutputPreservesInput() throws Throwable {
        verify(true, true, false, false, false);
    }

    @Test
    public void coalescedFramesResumeWithoutNewInput() throws Throwable {
        verify(false, false, false, false, false);
    }

    @Test
    public void separateFramesResumeInOrder() throws Throwable {
        verify(false, true, false, false, false);
    }

    @Test
    public void reservationPreservesDecodedFrame() throws Throwable {
        verify(false, true, true, false, false);
    }

    @Test
    public void closeReleasesPendingFrameAndUnreadBytes() throws Throwable {
        verify(false, true, true, true, false);
    }

    @Test
    public void eofDrainsReservedAndCoalescedFrames() throws Throwable {
        verify(false, false, true, false, true);
    }

    @Test
    public void decoderRejectsPartialFrameAtEof() throws Throwable {
        partialEof(false, true);
    }

    @Test
    public void duplexRejectsPartialFrameAtEof() throws Throwable {
        partialEof(true, true);
    }

    @Test
    public void decoderRejectsPartialPayloadAtEof() throws Throwable {
        partialEof(false, false);
    }

    @Test
    public void duplexRejectsPartialPayloadAtEof() throws Throwable {
        partialEof(true, false);
    }

    private void partialEof(boolean duplex, boolean headerOnly) throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> context[0] = ctx, VrtSoConfig.asServer());
            WebSocketFrameDecoder decoder = new WebSocketFrameDecoder(this.version, this.chunk);
            WebSocketFrameDuplex pair = new WebSocketFrameDuplex(this.version, this.chunk);
            ProtoQueue<HttpObject> src = new ProtoQueue<>(1);
            ProtoQueue<WebSocketFrame> dst = new ProtoQueue<>(1);

            byte[] wire = wire("AB");
            src.offerMessage(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(Arrays.copyOf(wire, headerOnly ? 1 : wire.length - 1)), 0));
            try {
                if (duplex) {
                    pair.onMessage(context[0], true, src, dst, new ProtoQueue<>(1), new ProtoQueue<>(1));
                } else {
                    decoder.onMessage(context[0], src, dst);
                }

                dst.clearAndRelease();
                try {
                    if (duplex) {
                        eofDriver.process(pair, context[0], src, dst, new ProtoQueue<>(1), new ProtoQueue<>(1));
                    } else {
                        eofDriver.process(decoder, context[0], src, dst);
                    }
                    fail("a partial wire frame must not become a successful EOF");
                } catch (SoInputCloseException expected) {
                    assertTrue(expected.getMessage().contains("WebSocket"));
                }
            } finally {
                decoder.onClose(context[0]);
                pair.onClose(context[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
            }
        });
    }

    @Test
    public void throwingOutputReleasesDecodedPayload() throws Throwable {
        autoCloseNeta(neta -> {
            long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> context[0] = ctx, VrtSoConfig.asServer());
            WebSocketFrameDecoder decoder = new WebSocketFrameDecoder(this.version, this.chunk);
            ProtoQueue<HttpObject> src = new ProtoQueue<>(2);
            ProtoQueue<WebSocketFrame> dst = new ProtoQueue<>(1) {
                @Override
                public boolean offerMessage(WebSocketFrame frame) {
                    throw new IllegalStateException("output failure");
                }
            };

            src.offerMessage(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(wire("AB")), 0));
            src.offerMessage(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(wire("CD")), 0));
            try {
                try {
                    decoder.onMessage(context[0], src, dst);
                    fail("output must fail");
                } catch (IllegalStateException expected) {
                    assertEquals("output failure", expected.getMessage());
                    assertEquals(1, src.queueSize());
                    decoder.onError(context[0], expected, () -> fail("the decoder must not clear the error"));
                }
            } finally {
                decoder.onClose(context[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            }
        });
    }

    private void verify(boolean prefilled, boolean separate, boolean reserve, boolean close, boolean eof) throws Throwable {
        autoCloseNeta(neta -> {
            long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            ProtoContext[] context = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> context[0] = ctx, VrtSoConfig.asServer());
            WebSocketFrameDecoder decoder = new WebSocketFrameDecoder(this.version, this.chunk);
            ProtoQueue<HttpObject> src = new ProtoQueue<>(2);
            ReservingOutput dst = new ReservingOutput();
            if (separate) {
                src.offerMessage(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(wire("AB")), 0));
                src.offerMessage(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(wire("CD")), 0));
            } else {
                ByteArrayOutputStream wire = new ByteArrayOutputStream();
                wire.write(wire("AB"));
                wire.write(wire("CD"));
                src.offerMessage(DefaultHttpByteBuf.newInstance(ByteBuf.wrap(wire.toByteArray()), 0));
            }

            if (prefilled) {
                dst.offerMessage(WebSocketUtils.textFrame("occupied"));
            }
            dst.reserve = reserve;

            try {
                ProtoStatus status = eof ? eofDriver.process(decoder, context[0], src, dst) : decoder.onMessage(context[0], src, dst);
                if (prefilled) {
                    assertEquals(2, src.queueSize(), "full output cannot consume input");
                } else if (separate) {
                    assertEquals(1, src.queueSize(), "the next wire object must remain queued");
                }
                if (eof) {
                    assertEquals(ProtoStatus.Next, status);
                }
                if (close) {
                    return;
                }

                if (prefilled || reserve) {
                    dst.clearAndRelease();
                }

                StringBuilder actual = new StringBuilder();
                int frames = 0;

                for (int attempt = 0; attempt < 8; attempt++) {
                    WebSocketFrame frame;
                    while ((frame = dst.takeMessage()) != null) {
                        try {
                            assertEquals(this.chunk == 1 && frames % 2 == 1 ? WebSocketOpcode.CONTINUATION : this.binary ? WebSocketOpcode.BINARY : WebSocketOpcode.TEXT, frame.opcode());
                            assertEquals(this.chunk != 1 || frames % 2 == 1, frame.isFinalFragment());
                            actual.append(frame.content().getString(0, frame.content().readableBytes(), StandardCharsets.US_ASCII));
                            frames++;
                        } finally {
                            frame.release();
                        }
                    }

                    status = eof ? eofDriver.process(decoder, context[0], src, dst) : decoder.onMessage(context[0], src, dst);
                }

                assertEquals("ABCD", actual.toString());
                assertEquals(this.chunk == 1 ? 4 : 2, frames);
                if (eof) {
                    assertEquals(ProtoStatus.Next, status);
                }
                assertFalse(src.hasMore());
            } finally {
                decoder.onClose(context[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "decoder-owned allocations must be released");
            }
        });
    }

    private byte[] wire(String text) {
        byte[] payload = text.getBytes(StandardCharsets.US_ASCII);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        if (this.version == WebSocketVersion.V0) {
            out.write(this.binary ? 128 : 0);
            if (this.binary) {
                out.write(payload.length);
            }
            out.writeBytes(payload);
            if (!this.binary) {
                out.write(255);
            }
        } else {
            out.write(129);
            out.write(payload.length | (this.masked ? 128 : 0));
            if (this.masked) {
                out.writeBytes(new byte[] { 1, 2, 3, 4 });
            }
            for (int index = 0; index < payload.length; index++)
                out.write(payload[index] ^ (this.masked ? (index % 4) + 1 : 0));
        }
        return out.toByteArray();
    }

    private static final class ReservingOutput extends ProtoQueue<WebSocketFrame> {
        private boolean reserve;

        private ReservingOutput() {
            super(1);
        }

        @Override
        public boolean offerMessage(WebSocketFrame frame) {
            if (this.reserve) {
                this.reserve = false;
                assertTrue(subQueue("reservation").offerMessage(WebSocketUtils.textFrame("occupied")));
            }
            return super.offerMessage(frame);
        }
    }
}
