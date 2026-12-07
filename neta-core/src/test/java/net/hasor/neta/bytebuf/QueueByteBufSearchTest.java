/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.data.ProtoQueue;
import org.junit.jupiter.api.Test;

public class QueueByteBufSearchTest extends QueueByteBufTestSupport {
    @Test
    public void test_search_respects_component_boundaries_and_reader_offsets() {
        byte[] data = "a\nbc\nd\nef\ng".getBytes(StandardCharsets.US_ASCII);
        for (int mode = 0; mode < 3; mode++) {
            for (int split = 1; split < data.length; split++) {
                ProtoQueue<ByteBuf> queue = newQueue();
                for (int part = 0; part < 2; part++) {
                    int from = part == 0 ? 0 : split;
                    int length = part == 0 ? split : data.length - split;
                    ByteBuf input;
                    if (mode == 0) {
                        byte[] padded = new byte[length + 2];
                        System.arraycopy(data, from, padded, 2, length);
                        input = ByteBuf.wrap(padded);
                    } else {
                        ByteBuffer buffer = mode == 1 ? ByteBuffer.allocate(length + 2) : ByteBuffer.allocateDirect(length + 2);
                        buffer.position(2);
                        buffer.put(data, from, length).flip();
                        input = ByteBuf.wrap(buffer.asReadOnlyBuffer());
                    }
                    input.skipReadableBytes(2);
                    queue.offerMessage(input);
                    queue.offerMessage(ByteBuf.EMPTY);
                }
                QueueByteBuf buffer = new QueueByteBuf(queue);
                try {
                    for (int start = 0; start <= data.length; start++) {
                        for (int limit = -1; limit <= data.length + 1; limit++) {
                            int first = -1;
                            int last = -1;

                            for (int i = start; i < Math.min(data.length, start + Math.max(0, limit)); i++) {
                                if (data[i] == '\n') {
                                    if (first < 0) {
                                        first = i - start;
                                    }
                                    last = i - start;
                                }
                            }

                            org.junit.jupiter.api.Assertions.assertEquals(first, buffer.expect((byte) '\n', limit));
                            org.junit.jupiter.api.Assertions.assertEquals(last, buffer.expectLast((byte) '\n', limit));
                            org.junit.jupiter.api.Assertions.assertEquals(start, buffer.readerIndex());
                        }
                        if (start < data.length) {
                            buffer.skipReadableBytes(1);
                        }
                    }
                    buffer.markReader();
                    offer(queue, "x\ny");
                    buffer.refresh();

                    org.junit.jupiter.api.Assertions.assertEquals(1, buffer.expect((byte) '\n', 3));
                    org.junit.jupiter.api.Assertions.assertEquals(1, buffer.expectLast((byte) '\n', 3));
                } finally {
                    buffer.free();
                    queue.clearAndRelease();
                }
            }
        }
    }

    @Test
    public void test_readString_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, "Hel");
        offer(queue, "lo ");
        offer(queue, "World");
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            String result = buf.readString(11, StandardCharsets.UTF_8);
            assert StringUtils.equals("Hello World", result);
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_getString_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, "AB");
        offer(queue, "CD");
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            String result = buf.getString(1, 2, StandardCharsets.US_ASCII);
            assert StringUtils.equals("BC", result);
            assert buf.readableBytes() == 4; // not consumed
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_readLine_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, "Hello\r");
        offer(queue, "\n");
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            String line = buf.readLine();
            assert StringUtils.equals("Hello", line) : "got: " + line;
            assert buf.readableBytes() == 0;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_expect_line_across_components() {
        ProtoQueue<ByteBuf> queue = newQueue();
        offer(queue, "GET /index.htm");
        offer(queue, "l HTTP/1.1\r\n");
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            int lineEnd = buf.expectLine();
            assert lineEnd >= 0;
            String line = buf.readString(lineEnd, StandardCharsets.US_ASCII);
            buf.skipReadableBytes(2); // skip \r\n
            assert StringUtils.equals("GET /index.html HTTP/1.1", line) : "got: " + line;
        } finally {
            buf.free();
        }
    }

    @Test
    public void test_random_access_with_binary_search() {
        // Access components in reverse order to exercise binary search
        ProtoQueue<ByteBuf> queue = newQueue();
        for (int i = 0; i < 10; i++) {
            offer(queue, new byte[] { (byte) (i * 10), (byte) (i * 10 + 1) });
        }
        QueueByteBuf buf = new QueueByteBuf(queue);
        try {
            // Access last component first
            assert buf.getByte(18) == (byte) 90;
            // Then first component
            assert buf.getByte(0) == 0;
            // Middle component
            assert buf.getByte(10) == 50;
        } finally {
            buf.free();
        }
    }
}
