/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Collection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "direct={0}, consumed={1}, order={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class PooledByteBufCompactionTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] {
                {false, 20, ByteOrder.BIG_ENDIAN}, {false, 32, ByteOrder.BIG_ENDIAN},
                {true, 20, ByteOrder.BIG_ENDIAN}, {true, 32, ByteOrder.BIG_ENDIAN},
                {false, 20, ByteOrder.LITTLE_ENDIAN}, {false, 32, ByteOrder.LITTLE_ENDIAN},
                {true, 20, ByteOrder.LITTLE_ENDIAN}, {true, 32, ByteOrder.LITTLE_ENDIAN}
        });
    }

    private final boolean direct;
    private final int consumed;
    private final ByteOrder order;

    public PooledByteBufCompactionTest(boolean direct, int consumed, ByteOrder order) {
        this.direct = direct;
        this.consumed = consumed;
        this.order = order;
    }

    @Test
    public void primitiveAccessFollowsTheRemainingStorage() {
        PooledByteBuf buffer = newBuffer(new ByteBufAllocatorMetric());
        try {
            byte[] data = new byte[96];
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) (i + 1);
            }
            buffer.writeBytes(data);
            buffer.markWriter();
            buffer.skipReadableBytes(consumed);
            buffer.discardReadBytes();

            ByteBuffer expected = ByteBuffer.wrap(data).order(order);
            expected.position(consumed);

            assertEquals(expected.get(), buffer.readByte());
            assertEquals(expected.getShort(), buffer.readInt16());
            assertEquals(expected.getInt(), buffer.readInt32());
            assertEquals(expected.getLong(), buffer.readInt64());

            int start = buffer.writerIndex();
            buffer.writeByte((byte) 0x53);
            buffer.writeInt16((short) 0x1234);
            buffer.writeInt32(0x12345678);
            buffer.writeInt64(0x123456789abcdef0L);
            buffer.markWriter();
            ByteBuffer written = ByteBuffer.allocate(15).order(order);
            written.put((byte) 0x53).putShort((short) 0x1234).putInt(0x12345678).putLong(0x123456789abcdef0L);
            for (int i = 0; i < written.capacity(); i++) {
                assertEquals(written.get(i), buffer.getByte(start + i - buffer.readerIndex()), "written byte " + i);
            }

            buffer.discardReadBytes();
            assertEquals(data[consumed + 15], buffer.readByte());
        } finally {
            buffer.release();
        }
    }

    @Test
    public void activeCapacityFollowsPrefixDiscard() {
        ByteBufAllocatorMetric metric = new ByteBufAllocatorMetric();
        PooledByteBuf buffer = newBuffer(metric);

        try {
            buffer.writeBytes(new byte[96]);
            buffer.markWriter();
            buffer.skipReadableBytes(consumed);
            buffer.discardReadBytes();

            assertEquals(128 - consumed, buffer.capacity());
            assertEquals(buffer.capacity(), metric.totalActiveBytes());
            assertEquals(1, metric.totalActiveAllocations());
        } finally {
            buffer.release();
        }

        assertEquals(0, metric.totalActiveBytes());
        assertEquals(0, metric.totalActiveAllocations());
    }

    private PooledByteBuf newBuffer(ByteBufAllocatorMetric metric) {
        ByteBufAllocator allocator = direct ? ByteBufUtils.POOLED_DIRECT_ALLOCATOR : ByteBufUtils.POOLED_HEAP_ALLOCATOR;
        BufferPool pool = new BufferPool(16, -1, 3);
        Buffer target = pool.requestBuffer(128, allocator);
        PooledByteBuf buffer = PooledByteBuf.RECYCLER.get();
        buffer.initBuffer(allocator, 128, 128, target, pool);
        buffer.initMetricTracking(metric, direct, target.capacity());
        buffer.order(order);
        return buffer;
    }
}
