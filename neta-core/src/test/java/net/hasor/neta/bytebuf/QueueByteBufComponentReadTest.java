/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import net.hasor.neta.channel.data.ProtoQueue;
import org.junit.jupiter.api.Test;

public class QueueByteBufComponentReadTest extends QueueByteBufTestSupport {
    @Test
    public void test_readByte_single_component() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 10, 20, 30 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.numComponents() == 1;
            assert buf.readByte() == 10;
            assert buf.readByte() == 20;
            assert buf.readByte() == 30;
            assert buf.readableBytes() == 0;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_readBytes_single_component() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3, 4, 5 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            byte[] dst = new byte[5];
            buf.readBytes(dst);
            assert dst[0] == 1;
            assert dst[1] == 2;
            assert dst[2] == 3;
            assert dst[3] == 4;
            assert dst[4] == 5;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_readInt32_single_component() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 0, 0, 1, 0 }); // 256 in big-endian
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.readInt32() == 256;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_readByte_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        offer(queue, new byte[] { 5 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.numComponents() == 3;
            assert buf.readableBytes() == 5;
            assert buf.readByte() == 1;
            assert buf.readByte() == 2;
            assert buf.readByte() == 3; // crosses component boundary
            assert buf.readByte() == 4;
            assert buf.readByte() == 5; // crosses component boundary
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_readBytes_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4, 5 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            byte[] dst = new byte[5];
            buf.readBytes(dst);
            assert dst[0] == 1;
            assert dst[1] == 2;
            assert dst[2] == 3;
            assert dst[3] == 4;
            assert dst[4] == 5;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_readInt32_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 0, 0 });     // first 2 bytes of int32
        offer(queue, new byte[] { 1, 0 });     // last 2 bytes of int32
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.readInt32() == 256;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_readInt64_across_three_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 0, 0, 0 });
        offer(queue, new byte[] { 0, 0, 0 });
        offer(queue, new byte[] { 0, 1 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.readInt64() == 1L;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_getByte_does_not_consume() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 42, 43, 44 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.getByte(0) == 42;
            assert buf.getByte(1) == 43;
            assert buf.getByte(2) == 44;
            assert buf.readableBytes() == 3; // not consumed
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_getByte_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 10, 20 });
        offer(queue, new byte[] { 30, 40 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.getByte(0) == 10;
            assert buf.getByte(1) == 20;
            assert buf.getByte(2) == 30;
            assert buf.getByte(3) == 40;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_getInt32_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 0, 0 });
        offer(queue, new byte[] { 4, 0 }); // 1024 in big-endian
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.getInt32(0) == 1024;
            assert buf.readableBytes() == 4; // not consumed
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_getBytes_into_array() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        offer(queue, new byte[] { 4, 5 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            byte[] dst = new byte[4];
            buf.getBytes(1, dst, 0, 4);
            assert dst[0] == 2;
            assert dst[1] == 3;
            assert dst[2] == 4;
            assert dst[3] == 5;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_getBuffer_into_bytebuf() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuf dst = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR.buffer(4);
            try {
                buf.getBuffer(0, dst, 4);
                dst.markWriter();
                assert dst.readByte() == 1;
                assert dst.readByte() == 2;
                assert dst.readByte() == 3;
                assert dst.readByte() == 4;
            } finally {
                dst.free();
            }
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_getBuffer_into_nio_bytebuffer() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 10, 20 });
        offer(queue, new byte[] { 30, 40 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuffer dst = ByteBuffer.allocate(4);
            buf.getBuffer(0, dst, 4);
            dst.flip();
            assert dst.get() == 10;
            assert dst.get() == 20;
            assert dst.get() == 30;
            assert dst.get() == 40;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_getUInt8_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { (byte) 0xFF });
        offer(queue, new byte[] { (byte) 0x80 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.getUInt8(0) == 255;
            assert buf.getUInt8(1) == 128;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_readUInt16_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { (byte) 0xFF });
        offer(queue, new byte[] { (byte) 0xFF });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.readUInt16() == 65535;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_readBuffer_into_bytebuf() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuf dst = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR.buffer(4);
            try {
                buf.readBuffer(dst, 4);
                dst.markWriter();
                assert dst.readableBytes() == 4;
                assert dst.readByte() == 1;
                assert dst.readByte() == 2;
                assert dst.readByte() == 3;
                assert dst.readByte() == 4;
                assert buf.readableBytes() == 0;
            } finally {
                dst.free();
            }
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_readBuffer_into_nio() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 10, 20 });
        offer(queue, new byte[] { 30 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuffer dst = ByteBuffer.allocate(3);
            buf.readBuffer(dst, 3);
            dst.flip();
            assert dst.get() == 10;
            assert dst.get() == 20;
            assert dst.get() == 30;
            assert buf.readableBytes() == 0;
        } finally {
            buf.free();
        }
    }
}
