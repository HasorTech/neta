/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import net.hasor.neta.channel.data.ProtoQueue;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class QueueByteBufOwnershipTest extends QueueByteBufTestSupport {
    @Test
    public void test_factory_creates_instance() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf != null;
            assert buf.readableBytes() == 3;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_factory_null_throws() {
        Assertions.assertThrows(NullPointerException.class, () -> {
            ByteBufUtils.queueBuffer(null);
        });
    }

    @Test
    public void test_empty_queue() {
        ProtoQueue<ByteBuf> queue = newQueue();
        QueueByteBuf buf = new QueueByteBuf(queue);

        try {
            assert buf.readableBytes() == 0;
            assert buf.numComponents() == 0;
            assert buf.capacity() == 0;
            assert !buf.isFree();
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_writeByte_throws() {
        Assertions.assertThrows(UnsupportedOperationException.class, () -> {
            ProtoQueue<ByteBuf> queue = newQueue();
            QueueByteBuf buf = new QueueByteBuf(queue);

            try {
                buf.writeByte((byte) 1);
            } finally {
                buf.free();
            }
        });
    }

    @Test
    public void test_writeBytes_throws() {
        Assertions.assertThrows(UnsupportedOperationException.class, () -> {
            ProtoQueue<ByteBuf> queue = newQueue();
            QueueByteBuf buf = new QueueByteBuf(queue);

            try {
                buf.writeBytes(new byte[] { 1, 2 });
            } finally {
                buf.free();
            }
        });
    }

    @Test
    public void test_writableBytes_is_zero() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.writableBytes() == 0;
            assert buf.writtenBytes() == 0;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_capacity_equals_total_readable() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4, 5 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.capacity() == 5;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_isDirect_is_false() {
        ProtoQueue<ByteBuf> queue = newQueue();
        QueueByteBuf buf = new QueueByteBuf(queue);

        try {
            assert !buf.isDirect();
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_queue_accessor() {
        ProtoQueue<ByteBuf> queue = newQueue();
        QueueByteBuf buf = new QueueByteBuf(queue);

        try {
            assert buf.queue() == queue;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_free_clears_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        buf.free();
        assert buf.isFree();
    }

    @Test
    public void test_readByte_after_free_throws() {
        Assertions.assertThrows(IllegalStateException.class, () -> {
            ProtoQueue<ByteBuf> queue = newQueue();
            offer(queue, new byte[] { 1 });
            QueueByteBuf buf = new QueueByteBuf(queue);
            buf.free();
            buf.readByte();
        });
    }

    @Test
    public void test_empty_buffers_in_queue_are_skipped() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[0]); // empty
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[0]); // empty
        offer(queue, new byte[] { 3 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.numComponents() == 2; // empty ones skipped
            assert buf.readableBytes() == 3;
            assert buf.readByte() == 1;
            assert buf.readByte() == 2;
            assert buf.readByte() == 3;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_large_number_of_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        for (int i = 0; i < 100; i++) {
            offer(queue, new byte[] { (byte) i });
        }
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.numComponents() == 100;
            assert buf.readableBytes() == 100;
            for (int i = 0; i < 100; i++) {
                assert buf.readByte() == (byte) i;
            }
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_toString_format() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            String s = buf.toString();
            assert s.startsWith("QueueByteBuf[");
        } finally {
            buf.free();
        }
    }
}
