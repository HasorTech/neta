/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.frames;
import java.util.Arrays;
import java.util.Collection;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.DefaultHttpByteBuf;
import net.hasor.neta.codec.http.HttpByteBuf;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "version={0},masked={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class WebSocketFrameOutputBackpressureTest extends AbstractWebSocketTest {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { WebSocketVersion.V13, false }, new Object[] { WebSocketVersion.V13, true }, new Object[] { WebSocketVersion.V0, false });
    }

    private final WebSocketVersion version;
    private final boolean          masked;

    public WebSocketFrameOutputBackpressureTest(WebSocketVersion version, boolean masked) {
        this.version = version;
        this.masked = masked;
    }

    @Test
    public void fullOutputPreservesInput() throws Throwable {
        verify(true, false);
    }

    @Test
    public void oneSlotDeliversBothFrames() throws Throwable {
        verify(false, false);
    }

    @Test
    public void sharedReservationPreservesInputAndReleasesRejectedBytes() throws Throwable {
        verify(false, true);
    }

    @Test
    public void throwingOutputReleasesBothLocalOwners() throws Throwable {
        verifyFailure();
    }

    private void verifyFailure() throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] endpoint = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> endpoint[0] = ctx, VrtSoConfig.asServer());
            WebSocketFrameEncoder encoder = new WebSocketFrameEncoder(this.version);
            ProtoQueue<WebSocketFrame> src = new ProtoQueue<>(2);
            ProtoQueue<HttpObject> dst = new ProtoQueue<>(1) {
                @Override
                public boolean offerMessage(HttpObject object) {
                    throw new IllegalStateException("output failure");
                }
            };

            ByteBuf first = ByteBuf.wrap(new byte[] { 'A' });
            ByteBuf second = ByteBuf.wrap(new byte[] { 'B' });
            byte[] mask = this.masked ? new byte[] { 1, 2, 3, 4 } : null;
            src.offerMessage(WebSocketUtils.textFrame(true, this.masked, mask, first.retain()));
            src.offerMessage(WebSocketUtils.textFrame(true, this.masked, mask, second.retain()));

            long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            try {
                try {
                    encoder.onMessage(endpoint[0], src, dst);
                    fail("encoding must fail");
                } catch (IllegalStateException failure) {
                    assertEquals("output failure", failure.getMessage());
                }

                assertEquals(1, src.queueSize());
                assertEquals(1, first.refCnt());
                assertEquals(2, second.refCnt());
                assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());

                ProtoQueue<HttpObject> recovered = new ProtoQueue<>(1);
                try {
                    encoder.onMessage(endpoint[0], src, recovered);
                    assertEncoded(recovered, 'B');
                    assertEquals(1, second.refCnt());
                } finally {
                    recovered.clearAndRelease();
                }
            } finally {
                encoder.onClose(endpoint[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                first.release();
                second.release();
            }
        });
    }

    private void verify(boolean prefilled, boolean reserve) throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] endpoint = new ProtoContext[1];
            openVirtualPipe(neta, ctx -> endpoint[0] = ctx, VrtSoConfig.asServer());
            WebSocketFrameEncoder encoder = new WebSocketFrameEncoder(this.version);
            ProtoQueue<WebSocketFrame> src = new ProtoQueue<>(2);
            ReservingOutput dst = new ReservingOutput();

            ByteBuf first = ByteBuf.wrap(new byte[] { 'x', 'A' });
            first.skipReadableBytes(1);
            ByteBuf second = ByteBuf.wrap(new byte[] { 'B' });
            src.offerMessage(WebSocketUtils.textFrame(true, this.masked, this.masked ? new byte[] { 1, 2, 3, 4 } : null, first.retain()));
            src.offerMessage(WebSocketUtils.textFrame(true, this.masked, this.masked ? new byte[] { 1, 2, 3, 4 } : null, second.retain()));

            long before = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            try {
                if (prefilled) {
                    dst.offerMessage(DefaultHttpByteBuf.newInstance(ByteBuf.EMPTY, 0));
                }
                dst.reserve = reserve;
                encoder.onMessage(endpoint[0], src, dst);
                assertEquals(prefilled || reserve ? 2 : 1, src.queueSize(), "unaccepted frames must stay in their source queue");
                if (prefilled || reserve) {
                    dst.clearAndRelease();
                    assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "rejected encoded output must not leak");
                    encoder.onMessage(endpoint[0], src, dst);
                }
                assertEncoded(dst, 'A');
                encoder.onMessage(endpoint[0], src, dst);

                assertEncoded(dst, 'B');
                assertFalse(src.hasMore());
                assertEquals(1, first.refCnt());
                assertEquals(1, second.refCnt());
                assertEquals(before, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            } finally {
                encoder.onClose(endpoint[0]);
                src.clearAndRelease();
                dst.clearAndRelease();
                first.release();
                second.release();
            }
        });
    }

    private void assertEncoded(ProtoQueue<HttpObject> dst, char text) {
        HttpObject object = dst.takeMessage();
        assertNotNull(object);
        try {
            ByteBuf content = ((HttpByteBuf) object).content();
            byte[] expected = this.version == WebSocketVersion.V0 ? new byte[] { 0, (byte) text, (byte) 255 } : this.masked ? new byte[] { (byte) 129, (byte) 129, 1, 2, 3, 4, (byte) (text ^ 1) } : new byte[] { (byte) 129, 1, (byte) text };
            byte[] actual = new byte[content.readableBytes()];
            content.getBytes(0, actual);
            assertArrayEquals(expected, actual);
        } finally {
            object.release();
        }
    }

    private static final class ReservingOutput extends ProtoQueue<HttpObject> {
        private boolean reserve;

        private ReservingOutput() {
            super(1);
        }

        @Override
        public boolean offerMessage(HttpObject object) {
            if (this.reserve) {
                this.reserve = false;
                assertTrue(subQueue("reservation").offerMessage(DefaultHttpByteBuf.newInstance(ByteBuf.EMPTY, 0)));
            }
            return super.offerMessage(object);
        }
    }
}
