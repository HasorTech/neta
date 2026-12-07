/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2FrameEncoderBoundaryTest extends AbstractHttp2Test {
    @Test
    public void invalidStreamIdsAreRejectedBeforeAllocation() throws Throwable {
        for (long stream : new long[] { -1, 0x80000000L, Long.MAX_VALUE }) {
            assertRejected(new Http2Frame(0, 0, stream));
        }
    }

    @Test
    public void invalidPayloadRangesAreRejectedBeforeAllocation() throws Throwable {
        for (int type : new int[] { Http2FrameType.DATA, Http2FrameType.PREFACE }) {
            for (int[] range : new int[][] { { -1, 1 }, { 0, -1 }, { 3, 0 }, { 1, 2 }, { Integer.MAX_VALUE, 1 } }) {
                assertRejected(new Http2Frame(type, 0, 0, new byte[2], range[0], range[1]));
            }
        }
    }

    @Test
    public void unrepresentableLengthsAreRejectedBeforeAllocation() throws Throwable {
        for (int length : new int[] { 0x1000000, Integer.MAX_VALUE }) {
            assertRejected(new Http2Frame(0, 0, 1, new byte[0], 0, length));
        }
    }

    @Test
    public void unrepresentableTypesAndFlagsAreRejectedBeforeAllocation() throws Throwable {
        for (int type : new int[] { -2, 256, Integer.MAX_VALUE }) {
            assertRejected(new Http2Frame(type, 0, 1));
        }
        for (int flags : new int[] { -1, 256, Integer.MAX_VALUE }) {
            assertRejected(new Http2Frame(0, flags, 1));
        }
    }

    @Test
    public void malformedStandardFramesAreRejectedBeforeAllocation() throws Throwable {
        for (Http2Frame frame : List.of(new Http2Frame(Http2FrameType.PREFACE, 0, 0, new byte[24]), Http2Frame.data(0, 0, new byte[0]), Http2Frame.data(1, Http2Flags.PADDED, new byte[0]), Http2Frame.data(1, Http2Flags.PADDED, new byte[] { 2, 0 }), Http2Frame.data(1, Http2Flags.PADDED, new byte[] { 1, 65, 9 }), Http2Frame.headers(1, Http2Flags.PRIORITY, new byte[4]), Http2Frame.headers(1, Http2Flags.PADDED, new byte[] { 1, 9 }), Http2Frame.priority(1, new byte[] { 0, 0, 0, 1, 0 }), Http2Frame.rstStream(1, new byte[3]), new Http2Frame(Http2FrameType.SETTINGS, 0, 1),
                Http2Frame.settings(0, new byte[1]), Http2Frame.settings(Http2Flags.ACK, new byte[6]), Http2Frame.settings(0, new byte[] { 0, 2, 0, 0, 0, 2 }), Http2Frame.pushPromise(1, 0, new byte[4]), Http2Frame.pushPromise(1, 0, new byte[] { 0, 0, 0, 3 }), Http2Frame.pushPromise(2, 0, new byte[] { 0, 0, 0, 4 }), Http2Frame.pushPromise(1, Http2Flags.PADDED, new byte[] { 1, 0, 0, 0, 2, 9 }), new Http2Frame(Http2FrameType.PING, 0, 1, new byte[8]), Http2Frame.ping(0, new byte[7]), Http2Frame.goaway(new byte[7]), Http2Frame.windowUpdate(0, new byte[] { (byte) 0x80, 0, 0, 0 }),
                Http2Frame.continuation(0, Http2Flags.END_HEADERS, new byte[0]))) {
            assertRejected(frame);
        }
    }

    private void assertRejected(Http2Frame frame) throws Throwable {
        try (Harness h = new Harness()) {
            assertTrue(h.src.offerMessage(frame));
            assertThrows(RuntimeException.class, h::run);
            assertFalse(h.dst.hasMore());
            assertEquals(0, h.allocator.attempts, "invalid metadata must not allocate output");
            h.assertReleased();
        }
    }

    @Test
    public void littleEndianAllocatorStillWritesNetworkOrder() throws Throwable {
        try (Harness h = new Harness()) {
            h.allocator.order = ByteOrder.LITTLE_ENDIAN;
            byte[] payload = { 7, 8, 9 };
            assertTrue(h.src.offerMessage(new Http2Frame(240, 0xa3, 0x12345678, payload)));
            h.run();
            ByteBuf encoded = h.dst.takeMessage();
            try {
                assertArrayEquals(frame(3, 240, 0xa3, 0x12345678, payload), encoded.asByteArray());
            } finally {
                encoded.release();
            }
            h.assertReleased();
        }
    }

    @Test
    public void maximumUnknownTypeIsNotAConnectionPreface() throws Throwable {
        try (Harness h = new Harness()) {
            byte[] payload = new byte[] { 9, 1, 2, 3, 8 };
            assertTrue(h.src.offerMessage(new Http2Frame(255, 0, Http2Frame.MAX_STREAM_ID, payload, 1, 3)));
            h.run();
            ByteBuf encoded = h.dst.takeMessage();
            try {
                assertArrayEquals(frame(3, 255, 0, 0x7fffffff, new byte[] { 1, 2, 3 }), encoded.asByteArray());
            } finally {
                encoded.release();
            }
            h.assertReleased();
        }
    }

    @Test
    public void extensionFieldsAndEmptyEndSlicesPreserveTheirWireValues() throws Throwable {
        try (Harness h = new Harness()) {
            assertTrue(h.src.offerMessage(new Http2Frame(240, 255, Http2Frame.MAX_STREAM_ID, new byte[3], 3, 0)));
            h.run();
            ByteBuf encoded = h.dst.takeMessage();
            try {
                assertArrayEquals(frame(0, 240, 255, 0x7fffffff), encoded.asByteArray());
            } finally {
                encoded.release();
            }
            h.assertReleased();
        }
    }

    @Test
    public void prefaceSliceIsWrittenWithoutAFrameHeader() throws Throwable {
        try (Harness h = new Harness()) {
            byte[] payload = new byte[CLIENT_PREFACE.length + 6];
            System.arraycopy(CLIENT_PREFACE, 0, payload, 3, CLIENT_PREFACE.length);
            assertTrue(h.src.offerMessage(new Http2Frame(Http2FrameType.PREFACE, 0, 0, payload, 3, CLIENT_PREFACE.length)));
            h.run();
            ByteBuf encoded = h.dst.takeMessage();
            try {
                assertArrayEquals(CLIENT_PREFACE, encoded.asByteArray());
            } finally {
                encoded.release();
            }
            h.assertReleased();
        }
    }

    @Test
    public void maximumWirePayloadIsNotTruncated() throws Throwable {
        try (Harness h = new Harness()) {
            byte[] payload = new byte[0xffffff];
            payload[0] = 12;
            payload[payload.length - 1] = 34;
            assertTrue(h.src.offerMessage(new Http2Frame(240, 0, 1, payload)));
            h.run();
            ByteBuf encoded = h.dst.takeMessage();
            try {
                assertEquals(payload.length + 9, encoded.readableBytes());
                for (int i = 0; i < 3; i++)
                    assertEquals(255, encoded.getByte(i) & 255);

                assertEquals(12, encoded.getByte(9));
                assertEquals(34, encoded.getByte(encoded.readableBytes() - 1));
            } finally {
                encoded.release();
            }
            h.assertReleased();
        }
    }

    @Test
    public void partialWritesAndLateFailuresReleaseTheUnpublishedBuffer() throws Throwable {
        for (boolean preface : new boolean[] { false, true }) {
            for (Failure failure : new Failure[] { Failure.SHORT_WRITE, Failure.WRITE_THROW, Failure.WRITE_ERROR, Failure.MARK_THROW, Failure.HEADER_THROW }) {
                if (preface && failure == Failure.HEADER_THROW) {
                    continue;
                }
                try (Harness h = new Harness()) {
                    h.allocator.failure = failure;
                    assertTrue(h.src.offerMessage(new Http2Frame(preface ? Http2FrameType.PREFACE : 240, 0, 0, CLIENT_PREFACE)));
                    Throwable error = assertThrows(Throwable.class, h::run);
                    if (failure == Failure.WRITE_ERROR) {
                        assertInstanceOf(OutOfMemoryError.class, error);
                    }

                    assertFalse(h.dst.hasMore(), "partial output must not be published: " + failure);
                    assertTrue(h.allocator.triggered, "failure must be injected: " + failure);
                    h.assertReleased();
                }
            }
        }
    }

    @Test
    public void allocationFailureDoesNotPublishPartialOutput() throws Throwable {
        for (Failure failure : new Failure[] { Failure.ALLOCATE_THROW, Failure.ALLOCATE_ERROR }) {
            try (Harness h = new Harness()) {
                h.allocator.failure = failure;
                assertTrue(h.src.offerMessage(Http2Frame.ping(0, new byte[8])));
                Throwable error = assertThrows(Throwable.class, h::run);
                if (failure == Failure.ALLOCATE_ERROR) {
                    assertInstanceOf(OutOfMemoryError.class, error);
                }

                assertTrue(h.allocator.triggered);
                assertFalse(h.dst.hasMore());
                h.assertReleased();
            }
        }
    }

    @Test
    public void blockedOutputDoesNotConsumeInputOrAllocate() throws Throwable {
        try (Harness h = new Harness()) {
            assertTrue(h.dst.offerMessage(ByteBuf.EMPTY));
            Http2Frame frame = Http2Frame.ping(0, new byte[8]);
            assertTrue(h.src.offerMessage(frame));
            assertEquals(ProtoStatus.Next, h.run());
            assertSame(frame, h.src.peekMessage());
            assertEquals(0, h.allocator.attempts);
            h.dst.clearAndRelease();

            assertEquals(ProtoStatus.Next, h.run());
            assertFalse(h.src.hasMore());
            assertEquals(17, h.dst.peekMessage().readableBytes());
            h.dst.clearAndRelease();
            h.assertReleased();
        }
    }

    @Test
    public void failedOutputAdmissionReleasesTheUnownedBuffer() throws Throwable {
        for (boolean throwsFailure : new boolean[] { false, true }) {
            try (Harness h = new Harness()) {
                ProtoQueue<ByteBuf> refusing = new ProtoQueue<>(1) {
                    @Override
                    public boolean offerMessage(ByteBuf output) {
                        if (throwsFailure) {
                            throw new IllegalStateException("injected output failure");
                        }
                        return false;
                    }
                };
                assertTrue(h.src.offerMessage(Http2Frame.ping(0, new byte[8])));
                assertThrows(RuntimeException.class, () -> h.encoder.onMessage(h.context, h.src, refusing));
                assertFalse(refusing.hasMore());
                h.assertReleased();
            }
        }
    }

    private final class Harness implements AutoCloseable {
        final TrackingAllocator      allocator = new TrackingAllocator();
        final ProtoQueue<Http2Frame> src       = new ProtoQueue<>(1);
        final ProtoQueue<ByteBuf>    dst       = new ProtoQueue<>(1);
        final NetManager             manager;
        final VirtualPipe            pipe;
        ProtoContext context;
        final Http2FrameEncoder encoder = new Http2FrameEncoder() {
            @Override
            public void onInit(String name, int size, ProtoContext context) {
                super.onInit(name, size, context);
                Harness.this.context = context;
            }
        };

        private Harness() throws Throwable {
            NetConfig config = new NetConfig();
            config.setBufAllocator(this.allocator);
            this.manager = new NetManager(config);
            this.pipe = openVirtualPipe(this.manager, ctx -> ctx.addLastEncoder("frame", this.encoder), VrtSoConfig.asClient());
            assertNotNull(this.context);
        }

        private ProtoStatus run() throws Throwable {
            return this.encoder.onMessage(this.context, this.src, this.dst);
        }

        private void assertReleased() {
            for (ByteBuf buffer : this.allocator.buffers)
                assertEquals(0, buffer.refCnt(), "unowned output retained");
            assertEquals(0, this.allocator.metric().totalActiveAllocations());
        }

        @Override
        public void close() throws Exception {
            this.src.clearAndRelease();
            this.dst.clearAndRelease();
            this.pipe.channel().closeNow();
            try {
                this.manager.shutdown();
            } finally {
                for (ByteBuf buffer : this.allocator.buffers) {
                    if (buffer.refCnt() > 0) {
                        buffer.release(buffer.refCnt());
                    }
                }
            }
        }
    }

    private enum Failure {
        NONE,
        SHORT_WRITE,
        WRITE_THROW,
        WRITE_ERROR,
        MARK_THROW,
        HEADER_THROW,
        ALLOCATE_THROW,
        ALLOCATE_ERROR
    }

    private static final class TrackingAllocator extends BasicByteBufAllocator {
        final List<ByteBuf> buffers = new ArrayList<>();
        Failure   failure = Failure.NONE;
        ByteOrder order   = ByteOrder.BIG_ENDIAN;
        int       attempts;
        boolean   triggered;

        private TrackingAllocator() {
            super(false, 256, 256);
        }

        @Override
        public ByteBuf buffer(int capacity) {
            this.attempts++;
            if (this.failure == Failure.ALLOCATE_THROW || this.failure == Failure.ALLOCATE_ERROR) {
                this.triggered = true;
                if (this.failure == Failure.ALLOCATE_ERROR) {
                    throw new OutOfMemoryError("injected allocation failure");
                }

                throw new IllegalStateException("injected allocation failure");
            }

            ByteBuf buffer = super.buffer(capacity).order(this.order);
            this.buffers.add(buffer);
            return new ByteBufProxy(buffer) {
                @Override
                public int writeBytes(byte[] src, int offset, int length) {
                    if (failure == Failure.SHORT_WRITE || failure == Failure.WRITE_THROW || failure == Failure.WRITE_ERROR) {
                        triggered = true;
                        if (failure == Failure.SHORT_WRITE) {
                            return super.writeBytes(src, offset, Math.max(0, length - 1));
                        }
                        if (failure == Failure.WRITE_ERROR) {
                            throw new OutOfMemoryError("injected write failure");
                        }

                        throw new IllegalStateException("injected write failure");
                    }
                    return super.writeBytes(src, offset, length);
                }

                @Override
                public void writeInt64(long value) {
                    if (failure == Failure.HEADER_THROW) {
                        triggered = true;
                        throw new IllegalStateException("injected header write failure");
                    }
                    super.writeInt64(value);
                }

                @Override
                public ByteBuf markWriter() {
                    if (failure == Failure.MARK_THROW) {
                        triggered = true;
                        throw new IllegalStateException("injected writer mark failure");
                    }
                    return super.markWriter();
                }
            };
        }

        @Override
        public boolean isDirect() {
            return false;
        }

        @Override
        public ByteBuffer jvmBuffer(int capacity) {
            return ByteBuffer.allocate(capacity);
        }
    }
}
