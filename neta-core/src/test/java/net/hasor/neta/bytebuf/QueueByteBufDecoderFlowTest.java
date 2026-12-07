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

public class QueueByteBufDecoderFlowTest extends QueueByteBufTestSupport {
    @Test
    public void test_protocol_decoder_simulation() {
        // Simulate a length-prefixed protocol decoder
        ProtoQueue<ByteBuf> queue = newQueue();

        // First message: a complete frame (4-byte length + payload)
        ByteBuf frame1 = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR.buffer(64);
        frame1.writeInt32(5);
        frame1.writeString("Hello", StandardCharsets.UTF_8);
        frame1.markWriter();
        byte[] frame1Data = frame1.asByteArray();
        frame1.free();
        offer(queue, frame1Data);

        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            // Decoder logic: check if enough data for length prefix
            assert buf.readableBytes() >= 4;
            int len = buf.readInt32();
            assert len == 5;

            // Check if enough data for payload
            assert buf.readableBytes() >= len;
            String payload = buf.readString(len, StandardCharsets.UTF_8);
            assert StringUtils.equals("Hello", payload);

            // Finalize the already-consumed prefix inside QueueByteBuf.
            buf.markReader();
            assert buf.readableBytes() == 0;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_protocol_decoder_fragmented_input() {
        // Simulate fragmented arrival: length in first ByteBuf, payload split across two
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 0, 0, 0, 5 }); // length = 5
        offer(queue, "He".getBytes(StandardCharsets.UTF_8));
        offer(queue, "llo".getBytes(StandardCharsets.UTF_8));

        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            int len = buf.readInt32();
            assert len == 5;
            String payload = buf.readString(len, StandardCharsets.UTF_8);
            assert StringUtils.equals("Hello", payload);
            buf.markReader();
            assert queue.queueSize() == 0;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_protocol_decoder_insufficient_data() {
        // Simulate insufficient data: length header received but payload incomplete
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, new byte[] { 0, 0, 0, 10 }); // length = 10
        offer(queue, "He".getBytes(StandardCharsets.UTF_8)); // only 2 bytes, need 10

        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            // Peek at length without consuming
            int len = buf.getInt32(0);
            assert len == 10;
            assert buf.readableBytes() < 4 + len; // not enough data

            // Don't consume, don't markReader
            // Queue remains unchanged
            assert queue.queueSize() == 2;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_multiple_frames_with_refresh() {
        ProtoQueue<ByteBuf> queue = newQueue();
        // First frame
        offer(queue, new byte[] { 0, 0, 0, 3 }); // length = 3
        offer(queue, "abc".getBytes(StandardCharsets.UTF_8));

        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            // Decode first frame
            int len1 = buf.readInt32();
            String payload1 = buf.readString(len1, StandardCharsets.UTF_8);
            assert StringUtils.equals("abc", payload1);
            buf.markReader();

            // Second frame arrives
            offer(queue, new byte[] { 0, 0, 0, 2 }); // length = 2
            offer(queue, "de".getBytes(StandardCharsets.UTF_8));
            buf.refresh();

            // Decode second frame
            int len2 = buf.readInt32();
            String payload2 = buf.readString(len2, StandardCharsets.UTF_8);
            assert StringUtils.equals("de", payload2);
            buf.markReader();

            assert buf.readableBytes() == 0;
        } finally {
            buf.free();
        }
    }
}
