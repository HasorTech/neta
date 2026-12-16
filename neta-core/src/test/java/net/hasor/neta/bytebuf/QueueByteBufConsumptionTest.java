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

public class QueueByteBufConsumptionTest extends QueueByteBufTestSupport {
    @Test
    public void discardSkipsEmptyMessagesWithoutReplayingDataOrTakingNewArrivals() throws Exception {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, "");
        offer(queue, "AB");
        offer(queue, "");
        offer(queue, "CD");
        offer(queue, "");

        try (QueueByteBuf buf = new QueueByteBuf(queue)) {
            Assertions.assertEquals(2, buf.numComponents());
            Assertions.assertEquals('A', buf.readByte());
            buf.markReader();
            Assertions.assertEquals(4, queue.queueSize());
            Assertions.assertEquals('B', queue.peekMessage().getByte(0));

            Assertions.assertEquals('B', buf.readByte());
            buf.markReader();
            Assertions.assertEquals(2, queue.queueSize());
            Assertions.assertEquals('C', queue.peekMessage().getByte(0));

            offer(queue, "E");
            buf.skipReadableBytes(2);
            buf.markReader();
            Assertions.assertEquals(1, queue.queueSize());
            buf.refresh();
            Assertions.assertEquals('E', buf.readByte());
            buf.markReader();
            Assertions.assertEquals(0, queue.queueSize());
        }
    }

    @Test
    public void test_refresh_only_appends_new_queue_messages() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });

        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.readableBytes() == 2;
            offer(queue, new byte[] { 3, 4, 5 });

            buf.refresh();

            assert buf.numComponents() == 2;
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
    public void test_markReader_consumes_fully_read_single() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert queue.queueSize() == 1;
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.readByte(); // 3
            buf.markReader();
            // ByteBuf fully consumed -> queue message skipped
            assert queue.queueSize() == 0;
            assert buf.numComponents() == 0;
            assert buf.readableBytes() == 0;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_markReader_consumes_fully_read_multiple() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        offer(queue, new byte[] { 5, 6 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert queue.queueSize() == 3;
            // Read 4 bytes -> consumes first two components entirely
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.readByte(); // 3
            buf.readByte(); // 4
            buf.markReader();
            assert queue.queueSize() == 1; // only third remains
            assert buf.numComponents() == 1;
            assert buf.readableBytes() == 2;
            assert buf.readByte() == 5;
            assert buf.readByte() == 6;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_markReader_consumes_partially_read() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        offer(queue, new byte[] { 4, 5, 6 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            // Read 4 bytes -> first component fully consumed, second partially (1 of 3)
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.readByte(); // 3
            buf.readByte(); // 4
            buf.markReader();
            assert queue.queueSize() == 1; // first skipped
            assert buf.numComponents() == 1;
            assert buf.readableBytes() == 2;
            assert buf.readByte() == 5;
            assert buf.readByte() == 6;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_markReader_no_read_is_noop() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.markReader(); // readerIndex == 0, no-op
            assert queue.queueSize() == 1;
            assert buf.readableBytes() == 3;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_markReader_then_continue_reading() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        offer(queue, new byte[] { 5, 6 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            // First read & mark
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.markReader();
            assert buf.readableBytes() == 4;
            assert queue.queueSize() == 2;

            // Second read & mark
            buf.readByte(); // 3
            buf.readByte(); // 4
            buf.readByte(); // 5
            buf.markReader();
            assert buf.readableBytes() == 1;
            assert queue.queueSize() == 1; // partial third remains in queue

            assert buf.readByte() == 6;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_markReader_resets_indices() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3, 4, 5 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.markReader(); // consumes first 2 bytes, resets readerIndex to 0
            assert buf.readerIndex() == 0;
            assert buf.readableBytes() == 3;
            assert buf.readByte() == 3;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_resetReader_after_markReader() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3, 4, 5 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.markReader(); // consume 1,2 from queue; mark at 0
            buf.readByte(); // 3
            buf.readByte(); // 4
            buf.resetReader(); // back to mark (0)
            assert buf.readableBytes() == 3;
            assert buf.readByte() == 3;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_discard_fully_consumed_single() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert queue.queueSize() == 1;
            buf.readByte();
            buf.readByte();
            buf.readByte();
            buf.discardReadBytes();
            // ByteBuf fully consumed -> queue message skipped
            assert queue.queueSize() == 0;
            assert buf.numComponents() == 0;
            assert buf.readableBytes() == 0;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_discard_fully_consumed_multiple() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        offer(queue, new byte[] { 5, 6 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert queue.queueSize() == 3;
            // Read 4 bytes -> consumes first two components entirely
            buf.readByte();
            buf.readByte();
            buf.readByte();
            buf.readByte();
            buf.discardReadBytes();
            assert queue.queueSize() == 1; // only third remains
            assert buf.numComponents() == 1;
            assert buf.readableBytes() == 2;
            assert buf.readByte() == 5;
            assert buf.readByte() == 6;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_discard_partially_consumed() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        offer(queue, new byte[] { 4, 5, 6 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            // Read 4 bytes -> first component fully consumed, second partially (1 of 3)
            buf.readByte();
            buf.readByte();
            buf.readByte();
            buf.readByte();
            buf.discardReadBytes();
            assert queue.queueSize() == 1; // first skipped
            assert buf.numComponents() == 1;
            assert buf.readableBytes() == 2;
            assert buf.readByte() == 5;
            assert buf.readByte() == 6;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_discard_no_read() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.discardReadBytes(); // readerIndex == 0, no-op
            assert queue.queueSize() == 1;
            assert buf.readableBytes() == 3;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_discard_then_continue_reading() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        offer(queue, new byte[] { 5, 6 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            // First read & discard
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.discardReadBytes();
            assert buf.readableBytes() == 4;
            assert queue.queueSize() == 2;

            // Second read & discard
            buf.readByte(); // 3
            buf.readByte(); // 4
            buf.readByte(); // 5
            buf.discardReadBytes();
            assert buf.readableBytes() == 1;
            assert queue.queueSize() == 1; // partial third remains in queue

            assert buf.readByte() == 6;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_refresh_picks_up_new_messages() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            assert buf.readableBytes() == 2;

            // Add more data to queue
            offer(queue, new byte[] { 3, 4 });
            assert buf.readableBytes() == 2; // not yet refreshed

            buf.refresh();
            assert buf.readableBytes() == 4; // now includes new data
            assert buf.numComponents() == 2;

            assert buf.readByte() == 1;
            assert buf.readByte() == 2;
            assert buf.readByte() == 3;
            assert buf.readByte() == 4;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_refresh_after_discard() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.discardReadBytes();
            assert buf.readableBytes() == 0;

            // Add new data
            offer(queue, new byte[] { 3, 4 });
            buf.refresh();
            assert buf.readableBytes() == 2;
            assert buf.readByte() == 3;
            assert buf.readByte() == 4;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_refresh_after_markReader() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.markReader(); // consume from queue
            assert buf.readableBytes() == 0;

            // Add new data
            offer(queue, new byte[] { 3, 4 });
            buf.refresh();
            assert buf.readableBytes() == 2;
            assert buf.readByte() == 3;
            assert buf.readByte() == 4;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_refresh_no_new_data() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.refresh(); // no-op, no new data
            assert buf.readableBytes() == 2;
            assert buf.numComponents() == 1;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_refresh_chaining() {
        ProtoQueue<ByteBuf> queue = newQueue();
        QueueByteBuf buf = new QueueByteBuf(queue);

        try {
            QueueByteBuf result = buf.refresh();
            assert result == buf;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_resetReader_reverts_position() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.resetReader(); // back to start
            assert buf.readableBytes() == 3;
            assert buf.readByte() == 1;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_skipReadableBytes() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3, 4, 5 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.skipReadableBytes(3);
            assert buf.readableBytes() == 2;
            assert buf.readByte() == 4;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_refresh_after_free_throws() {
        Assertions.assertThrows(IllegalStateException.class, () -> {
            ProtoQueue<ByteBuf> queue = newQueue();
            QueueByteBuf buf = new QueueByteBuf(queue);
            buf.free();
            buf.refresh();
        });
    }

    @Test
    public void test_markReader_after_queue_consumption() {
        // Simulate the handler pattern: read -> markReader
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.markReader(); // consume first message

            // Queue should have 1 remaining message
            assert queue.queueSize() == 1;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_no_markReader_keeps_queue_unchanged() {
        // Simulate probing buffered bytes, then rewinding QueueByteBuf's local reader cursor.
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            buf.readByte(); // 1
            buf.readByte(); // 2
            buf.readByte(); // 3
            buf.resetReader(); // rewind local reader cursor

            // Underlying queue is unchanged because markReader() was never called.
            assert queue.queueSize() == 2;
        } finally {
            buf.free();
        }
    }
}
