/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.sse;
import java.util.ArrayList;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.TooLongFrameException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class SseCodecTest {
    @ParameterizedTest
    @ValueSource(strings = { "\n", "\r", "\r\n" })
    void oneByteAtATimeHandlesBomUtf8AndControlBlocks(String eol) {
        String text = String.join(eol, "\uFEFF: heartbeat", "id: 7", "retry: 123", "", "event: update", "data: 中文😀", "data:  two", "", "id: bad\0id", "retry: +2", "Data: skip", "data", "", "id", "retry: 9999999999999999999999", "data: end", "", "data: unfinished", "");
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<SseEvent>(1);
        var decoder = new SseDecoder();
        var events = new ArrayList<SseEvent>();
        for (byte b : text.getBytes(UTF_8)) {
            src.offerMessage(ByteBuf.wrap(new byte[] { b }));
            decoder.onMessage(null, src, dst);
            if (dst.hasMore()) {
                events.add(dst.takeMessage());
            }
        }
        src.offerMessage(ByteBuf.LAST);
        decoder.onMessage(null, src, dst);
        assertFalse(dst.hasMore());
        assertEquals(3, events.size());
        assertEquals("update", events.get(0).getEvent());
        assertEquals("中文😀\n two", events.get(0).getData());
        assertEquals("7", events.get(1).getId());
        assertEquals("message", events.get(1).getEvent());
        assertEquals("", events.get(1).getData());
        assertEquals("", events.get(2).getId());
        assertEquals(123L, events.get(2).getRetry());
    }

    @Test
    void singleSlotLeavesSecondEventInSourceAndResetsAtBoundary() {
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<SseEvent>(1);
        var decoder = new SseDecoder();
        ByteBuf data = ByteBuf.last(bytes("id:x\ndata:a\n\ndata:b\n\ndata:c"));
        src.offerMessage(data);
        try {
            decoder.onMessage(null, src, dst);
            int remaining = data.readableBytes();
            assertTrue(remaining > 0);
            decoder.onMessage(null, src, dst);
            assertEquals(remaining, data.readableBytes());
            assertEquals("a", dst.takeMessage().getData());
            decoder.onMessage(null, src, dst);
            assertEquals("x", dst.takeMessage().getId());
            decoder.onMessage(null, src, dst);
            assertEquals(0, data.refCnt());
            src.offerMessage(bytes("\uFEFFdata:d\n\n"));
            decoder.onMessage(null, src, dst);
            var next = dst.takeMessage();
            assertNull(next.getId());
            assertEquals("d", next.getData());
        } finally {
            src.clearAndRelease();
        }
    }

    @Test
    void duplexPreservesEmptyLinesAndDoesNotTurnTextIntoFields() {
        var duplex = new SseDuplex();
        var events = new ProtoQueue<SseEvent>(3);
        var wire = new ProtoQueue<ByteBuf>(1);
        var decoded = new ProtoQueue<SseEvent>(1);
        events.offerMessage(SseEvent.comment("ping\nid: ignored"));
        events.offerMessage(SseEvent.control("42", 3000L));
        events.offerMessage(new SseEvent("  hello\r\nid: text\r"));
        while (events.hasMore()) {
            duplex.onMessage(null, false, wire, decoded, events, wire);
            duplex.onMessage(null, true, wire, decoded, events, wire);
        }
        assertEquals(1, decoded.queueSize());
        var event = decoded.takeMessage();
        assertEquals("  hello\nid: text\n", event.getData());
        assertEquals("42", event.getId());
        assertEquals(3000L, event.getRetry());
    }

    @Test
    void emptyFlushDoesNotCompleteTheCurrentBlock() {
        var decoder = new SseDecoder();
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<SseEvent>(1);
        src.offerMessage(bytes("data: one\n"));
        decoder.onMessage(null, src, dst);
        src.offerMessage(ByteBuf.EMPTY);
        decoder.onMessage(null, src, dst);
        assertFalse(dst.hasMore());
        src.offerMessage(bytes("\n"));
        decoder.onMessage(null, src, dst);
        assertEquals("one", dst.takeMessage().getData());
    }

    @Test
    void rejectsOversizedBlocksAcrossBuffersAndReleasesInput() {
        var decoder = new SseDecoder(10);
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<SseEvent>(1);
        src.offerMessage(bytes("data:a\n"));
        decoder.onMessage(null, src, dst);
        var input = bytes("data:b\n\n");
        src.offerMessage(input);
        assertThrows(TooLongFrameException.class, () -> decoder.onMessage(null, src, dst));
        assertEquals(0, input.refCnt());
    }

    @Test
    void rejectsControlFieldInjection() {
        assertThrows(IllegalArgumentException.class, () -> new SseEvent("id\n", "type", "data", null));
        assertThrows(IllegalArgumentException.class, () -> new SseEvent("id", "type\r", "data", null));
        assertThrows(IllegalArgumentException.class, () -> SseEvent.control("\0", null));
        assertThrows(IllegalArgumentException.class, () -> SseEvent.control(null, -1L));
    }

    private static ByteBuf bytes(String text) {
        return ByteBuf.wrap(text.getBytes(UTF_8));
    }
}
