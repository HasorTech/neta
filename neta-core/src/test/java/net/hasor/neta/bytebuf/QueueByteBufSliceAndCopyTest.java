/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.data.ProtoQueue;
import org.junit.jupiter.api.Test;

public class QueueByteBufSliceAndCopyTest extends QueueByteBufTestSupport {
    @Test
    public void test_copy_single_component() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuf copy = buf.copy();
            try {
                assert copy.readableBytes() == 3;
                assert copy.readByte() == 1;
                assert copy.readByte() == 2;
                assert copy.readByte() == 3;
                // Original unchanged
                assert buf.readableBytes() == 3;
            } finally {
                copy.free();
            }
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_copy_multi_component() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuf copy = buf.copy();
            try {
                assert copy.readableBytes() == 4;
                assert copy.readByte() == 1;
                assert copy.readByte() == 2;
                assert copy.readByte() == 3;
                assert copy.readByte() == 4;
            } finally {
                copy.free();
            }
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_copy_empty() {
        ProtoQueue<ByteBuf> queue = newQueue();
        QueueByteBuf buf = new QueueByteBuf(queue);

        try {
            ByteBuf copy = buf.copy();
            assert copy.readableBytes() == 0;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_sliceOff_single_component() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3, 4, 5 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuf front = buf.sliceOff(3);
            try {
                assert front.readableBytes() == 3;
                assert front.readByte() == 1;
                assert front.readByte() == 2;
                assert front.readByte() == 3;
                assert buf.readableBytes() == 2;
                assert buf.readByte() == 4;
                assert buf.readByte() == 5;
            } finally {
                front.free();
            }
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_sliceOff_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        offer(queue, new byte[] { 5, 6 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuf front = buf.sliceOff(3);
            try {
                assert front instanceof CompositeByteBuf;
                assert front.readableBytes() == 3;
                assert front.readByte() == 1;
                assert front.readByte() == 2;
                assert front.readByte() == 3;
                // first component fully consumed, second partially
                assert buf.readableBytes() == 3;
                assert buf.readByte() == 4;
                assert buf.readByte() == 5;
                assert buf.readByte() == 6;
            } finally {
                front.free();
            }
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_sliceOff_partial_view_survives_queue_consumption() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, "abc");
        offer(queue, "def");
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuf front = buf.sliceOff(4);
            try {
                assert StringUtils.equals("abcd", front.readString(front.readableBytes(), StandardCharsets.US_ASCII));
                assert StringUtils.equals("ef", buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII));
            } finally {
                front.free();
            }
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_slice_view_survives_queue_consumption() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, "abc");
        offer(queue, "def");
        QueueByteBuf buf = new QueueByteBuf(queue);
        ByteBuf slice = buf.slice(1, 4);

        try {
            buf.skipReadableBytes(buf.readableBytes());
            buf.discardReadBytes();
            buf.release();

            assert StringUtils.equals("bcde", slice.readString(slice.readableBytes(), StandardCharsets.US_ASCII));
        } finally {
            slice.release();
            if (!buf.isFree()) {
                buf.release();
            }
        }
    }

    @Test
    public void test_slice_has_independent_indices() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, "abc");
        QueueByteBuf buf = new QueueByteBuf(queue);
        ByteBuf slice = buf.slice(0, 3);

        try {
            assert StringUtils.equals("abc", slice.readString(slice.readableBytes(), StandardCharsets.US_ASCII));
            assert StringUtils.equals("abc", buf.readString(buf.readableBytes(), StandardCharsets.US_ASCII));
        } finally {
            slice.release();
            buf.release();
        }
    }

    @Test
    public void test_sliceOff_exact_component_boundary() {
        // sliceOff at exact component boundary should be fully zero-copy
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        offer(queue, new byte[] { 5, 6 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuf front = buf.sliceOff(4); // exactly first 2 components
            try {
                assert front instanceof CompositeByteBuf;
                assert front.readableBytes() == 4;
                assert front.readByte() == 1;
                assert front.readByte() == 2;
                assert front.readByte() == 3;
                assert front.readByte() == 4;
                assert buf.readableBytes() == 2;
                assert buf.readByte() == 5;
                assert buf.readByte() == 6;
            } finally {
                front.free();
            }
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_sliceOff_zero_returns_empty() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2, 3 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            ByteBuf front = buf.sliceOff(0);
            assert front.readableBytes() == 0;
            assert buf.readableBytes() == 3;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_asByteArray() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 1, 2 });
        offer(queue, new byte[] { 3, 4 });
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            byte[] arr = buf.asByteArray();
            assert arr.length == 4;
            assert arr[0] == 1;
            assert arr[1] == 2;
            assert arr[2] == 3;
            assert arr[3] == 4;
        } finally {
            buf.free();
        }
    }
}
