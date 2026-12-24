/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.List;
import java.util.Map;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.SoEventObject;
import net.hasor.neta.channel.SoInputCloseEvent;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.TooLongFrameException;
import net.hasor.neta.codec.ai.mcp.McpDecoder;
import net.hasor.neta.codec.ai.mcp.McpDuplex;
import net.hasor.neta.codec.ai.mcp.McpEncoder;
import net.hasor.neta.codec.ai.mcp.McpMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class AiStreamTest {
    private static final String PING = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}";

    @Test
    void oneByteChunksIncludingUnicodeLongStringsAndNestedObjects() {
        String text = "中文\n😀".repeat(3000);
        var params = Map.of("name", "echo", "arguments", Map.of("values", List.of(List.of(text), false)));
        var message = new McpMessage(Map.of("jsonrpc", "2.0", "id", "id", "method", "tools/call", "params", params));
        var codec = new McpDuplex();
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<McpMessage>(1);
        dst.offerMessage(message);
        codec.onMessage(null, false, null, null, dst, src);
        ByteBuf bytes = src.takeMessage();
        try {
            while (bytes.readableBytes() > 0) {
                assertFalse(dst.hasMore());
                src.offerMessage(ByteBuf.wrap(new byte[] { bytes.readByte() }));
                codec.onMessage(null, true, src, dst, null, null);
            }
            assertEquals(message.getFields(), dst.takeMessage().getFields());
        } finally {
            bytes.release();
        }
    }

    @Test
    void singleSlotStopsAtLineAndResumesWithoutMoreInput() {
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<McpMessage>(1);
        var decoder = new McpDecoder();
        src.offerMessage(ByteBuf.wrap((PING + "\r\n" + PING + "\n").getBytes(UTF_8)));
        decoder.onMessage(null, src, dst);
        assertEquals(PING.length() + 1, src.peekMessage().readableBytes());
        decoder.onMessage(null, src, dst);
        assertEquals(1L, dst.takeMessage().getId());
        decoder.onMessage(null, src, dst);
        assertEquals("ping", dst.takeMessage().getMethod());
        assertFalse(src.hasMore());
    }

    @Test
    void jsonBodiesAndEmptyFlushes() {
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<McpMessage>(1);
        var decoder = new McpDecoder(AiFraming.JSON);
        for (int i = 0; i < 2; i++) {
            src.offerMessage(ByteBuf.wrap("{\n".getBytes(UTF_8)));
            decoder.onMessage(null, src, dst);
            src.offerMessage(ByteBuf.EMPTY);
            decoder.onMessage(null, src, dst);
            assertFalse(dst.hasMore());
            src.offerMessage(ByteBuf.last(ByteBuf.wrap(PING.substring(1).getBytes(UTF_8))));
            decoder.onMessage(null, src, dst);
            assertEquals("ping", dst.takeMessage().getMethod());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { PING, PING + PING + "\n", PING + " garbage\n", "\n", "{\n}\n", "{\"a\":1\n" })
    void invalidStdioFraming(String wire) {
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<McpMessage>(1);
        src.offerMessage(ByteBuf.last(ByteBuf.wrap(wire.getBytes(UTF_8))));
        var decoder = new McpDecoder();
        for (long line = 0; line < wire.lines().count(); line++) {
            assertThrows(BadFrameException.class, () -> decoder.onMessage(null, src, dst));
            assertFalse(dst.hasMore());
        }
        assertFalse(src.hasMore());
    }

    @Test
    void inputCloseWaitsForBlockedMessage() {
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<McpMessage>(1);
        var decoder = new McpDecoder();
        src.offerMessage(ByteBuf.wrap((PING + "\n" + PING + "\n").getBytes(UTF_8)));
        decoder.onMessage(null, src, dst);
        var end = new SoInputCloseEvent();
        decoder.onEvent(null, SoEventObject.of(null, SoInputCloseEvent.class, end));
        decoder.onMessage(null, src, dst);
        assertFalse(end.defer().isDone());
        dst.takeMessage();
        decoder.onMessage(null, src, dst);
        assertTrue(end.defer().isDone());
        assertEquals("ping", dst.takeMessage().getMethod());
    }

    @Test
    void incompleteJsonAtEndOfInput() {
        var decoder = new McpDecoder(AiFraming.JSON);
        var src = new ProtoQueue<ByteBuf>(1);
        src.offerMessage(ByteBuf.last(ByteBuf.wrap("{".getBytes(UTF_8))));
        assertThrows(BadFrameException.class, () -> decoder.onMessage(null, src, new ProtoQueue<>(1)));
    }

    @Test
    void byteLimitsApplyAcrossFragments() {
        for (var framing : AiFraming.values()) {
            var decoder = new McpDecoder(framing, PING.length() - 1);
            var src = new ProtoQueue<ByteBuf>(1);
            var dst = new ProtoQueue<McpMessage>(1);
            src.offerMessage(ByteBuf.wrap(PING.substring(0, 3).getBytes(UTF_8)));
            decoder.onMessage(null, src, dst);
            src.offerMessage(ByteBuf.wrap(PING.substring(3).getBytes(UTF_8)));
            assertThrows(TooLongFrameException.class, () -> decoder.onMessage(null, src, dst));
            assertThrows(TooLongFrameException.class, () -> new McpEncoder(framing, 5).encode(new McpDecoder().decode(PING)));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "[]", "[{}]", "null", PING + " {}", PING + "x", "{\"id\":null,\"id\":1,\"jsonrpc\":\"2.0\",\"method\":\"ping\"}" })
    void invalidDocuments(String wire) {
        assertThrows(BadFrameException.class, () -> new McpDecoder().decode(wire));
    }

    @ParameterizedTest
    @ValueSource(strings = { "{\"jsonrpc\":\"2.0\",\"id\":null,\"method\":\"ping\"}", "{\"jsonrpc\":\"2.0\",\"id\":1.3,\"method\":\"ping\"}", "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{},\"method\":\"ping\"}", "{\"jsonrpc\":\"2.0\",\"error\":{\"code\":\"1\",\"message\":\"x\"}}" })
    void envelopeFieldsAreOpaque(String wire) {
        var message = new McpDecoder().decode(wire);
        var bytes = new McpEncoder().encode(message);
        try {
            assertEquals(wire + "\n", bytes.readString(bytes.readableBytes(), UTF_8));
        } finally {
            bytes.release();
        }
    }
}
