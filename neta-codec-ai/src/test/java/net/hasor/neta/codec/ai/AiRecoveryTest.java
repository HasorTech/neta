/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.CodecException;
import net.hasor.neta.codec.TooLongFrameException;
import net.hasor.neta.codec.ai.mcp.McpDecoder;
import net.hasor.neta.codec.ai.mcp.McpDuplex;
import net.hasor.neta.codec.ai.mcp.McpMessage;
import org.junit.jupiter.api.Test;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class AiRecoveryTest {
    @Test
    void invalidLinesDoNotConsumeTheNextMessageUnderBackpressure() {
        var decoder = new McpDecoder(AiFraming.JSON_LINES, 16);
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<McpMessage>(1);
        var bytes = ByteBuf.wrap("{\"id\":1}\n{?}\n\n{}{}\n{\"id\":2}\n".getBytes(UTF_8));
        src.offerMessage(bytes);
        decoder.onMessage(null, src, dst);
        assertEquals(1L, dst.takeMessage().getId());
        for (int i = 0; i < 3; i++) {
            assertThrows(BadFrameException.class, () -> decoder.onMessage(null, src, dst));
        }
        decoder.onMessage(null, src, dst);
        assertEquals(2L, dst.takeMessage().getId());
        assertEquals(0, bytes.refCnt());
    }

    @Test
    void discardOversizeUntilBoundaryAcrossChunks() {
        for (var framing : AiFraming.values()) {
            var decoder = new McpDecoder(framing, 16);
            var src = new ProtoQueue<ByteBuf>(1);
            var dst = new ProtoQueue<McpMessage>(1);
            src.offerMessage(ByteBuf.wrap("{\"x\":\"01234567890123456789".getBytes(UTF_8)));
            assertThrows(TooLongFrameException.class, () -> decoder.onMessage(null, src, dst));
            for (int i = 0; i < 128; i++) {
                var chunk = ByteBuf.wrap(new byte[8192]);
                src.offerMessage(chunk);
                decoder.onMessage(null, src, dst);
                assertEquals(0, chunk.refCnt());
                assertFalse(dst.hasMore());
            }
            if (framing == AiFraming.JSON) {
                src.offerMessage(ByteBuf.last(ByteBuf.EMPTY));
                decoder.onMessage(null, src, dst);
                src.offerMessage(ByteBuf.last(ByteBuf.wrap("{}".getBytes(UTF_8))));
            } else {
                src.offerMessage(ByteBuf.wrap("discard\n{}\n".getBytes(UTF_8)));
            }
            decoder.onMessage(null, src, dst);
            assertTrue(dst.hasMore());
        }
    }

    @Test
    void pipelineReportsErrorsAndKeepsDeliveringUntilEof() throws Throwable {
        try (var manager = new NetManager()) {
            var channel = manager.connectSync(new VrtSocketAddress(1), ctx -> ctx.addLast("mcp", new McpDuplex(AiFraming.JSON_LINES, 16)), VrtSoConfig.asServer());
            var errors = new ArrayList<Class<?>>();
            var ids = new ArrayList<Object>();
            channel.subscribeEvent(p -> {
                if (p.getEvent().getData() instanceof CodecException error) {
                    errors.add(error.getClass());
                }
            });
            channel.subscribe(PlayLoad::isInbound, p -> ids.add(((McpMessage) p.getData()).getId()));
            channel.notifyRcvSingle(ByteBuf.wrap("{?}\n{\"id\":1}\n012345678901234567890\n{\"id\":2}\n{".getBytes(UTF_8)));
            channel.notifyInputClosed();
            channel.whenEventsDelivered().get(5, TimeUnit.SECONDS);
            assertEquals(List.of(1L, 2L), ids);
            assertEquals(List.of(BadFrameException.class, TooLongFrameException.class, BadFrameException.class), errors);
        }
    }

    @Test
    void malformedBodyDoesNotPoisonNextBody() {
        var decoder = new McpDecoder(AiFraming.JSON);
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<McpMessage>(1);
        src.offerMessage(ByteBuf.wrap("{\"bad\":!".getBytes(UTF_8)));
        assertThrows(BadFrameException.class, () -> decoder.onMessage(null, src, dst));
        src.offerMessage(ByteBuf.last(ByteBuf.wrap("{\"id\":1}".getBytes(UTF_8))));
        decoder.onMessage(null, src, dst);
        assertFalse(dst.hasMore());
        src.offerMessage(ByteBuf.last(ByteBuf.wrap("{\"id\":2}".getBytes(UTF_8))));
        decoder.onMessage(null, src, dst);
        assertEquals(2L, dst.takeMessage().getId());
    }
}
