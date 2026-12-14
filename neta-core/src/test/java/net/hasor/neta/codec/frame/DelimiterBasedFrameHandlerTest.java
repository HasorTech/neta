/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.frame;
import java.io.IOException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.DelimiterBasedFrameHandler;
import net.hasor.neta.codec.TooLongFrameException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class DelimiterBasedFrameHandlerTest {
    private final ProtoQueue<ByteBuf> input  = new ProtoQueue<>(8);
    private final ProtoQueue<ByteBuf> output = new ProtoQueue<>(1);

    @AfterEach
    void release() {
        input.clearAndRelease();
        output.clearAndRelease();
    }

    @Test
    void splitDelimiterAndSingleSlot() throws IOException {
        var decoder = new DelimiterBasedFrameHandler(3, "||".getBytes(UTF_8));
        ByteBuf first = ByteBuf.wrap("AB".getBytes(UTF_8));
        input.offerMessage(first);
        input.offerMessage(ByteBuf.wrap("C|".getBytes(UTF_8)));
        decoder.onMessage(null, input, output);
        assertFalse(output.hasMore());

        input.offerMessage(ByteBuf.wrap("|DEF||".getBytes(UTF_8)));
        decoder.onMessage(null, input, output);
        decoder.onMessage(null, input, output);
        assertEquals("ABC", new String(output.peekMessage().asByteArray(), UTF_8));
        assertEquals(5, input.peekMessage().readableBytes());
        output.clearAndRelease();
        assertEquals(0, first.refCnt());

        decoder.onMessage(null, input, output);
        assertEquals("DEF", new String(output.peekMessage().asByteArray(), UTF_8));
        assertFalse(input.hasMore());
    }

    @Test
    void emptyAndOverlappingDelimiters() throws IOException {
        var decoder = new DelimiterBasedFrameHandler(3, new byte[] { 10 }, new byte[] { 13, 10 });
        input.offerMessage(ByteBuf.wrap("\nABC\r\n".getBytes(UTF_8)));
        decoder.onMessage(null, input, output);
        assertEquals(0, output.peekMessage().readableBytes());
        output.clearAndRelease();
        decoder.onMessage(null, input, output);
        assertEquals("ABC", new String(output.peekMessage().asByteArray(), UTF_8));
        assertFalse(input.hasMore());
    }

    @Test
    void multipleFramesAndUnfinishedTail() throws IOException {
        var decoder = new DelimiterBasedFrameHandler();
        var frames = new ProtoQueue<ByteBuf>(4);
        try {
            input.offerMessage(ByteBuf.wrap(new byte[] { 1, 0, 2, 0, 3 }));
            decoder.onMessage(null, input, frames);
            assertEquals(2, frames.queueSize());
            assertEquals(1, frames.peekMessage().getByte(0));
            frames.skipMessage(1);
            assertEquals(2, frames.peekMessage().getByte(0));
            assertEquals(1, input.peekMessage().readableBytes());
            assertEquals(3, input.peekMessage().getByte(0));
        } finally {
            frames.clearAndRelease();
        }
    }

    @Test
    void oversizeAndInvalidConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new DelimiterBasedFrameHandler(1, new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> new DelimiterBasedFrameHandler(0, new byte[] { 0 }));
        var decoder = new DelimiterBasedFrameHandler(3, new byte[] { 0 });
        input.offerMessage(ByteBuf.wrap("ABCD".getBytes(UTF_8)));
        assertThrows(TooLongFrameException.class, () -> decoder.onMessage(null, input, output));
        var multi = new DelimiterBasedFrameHandler(3, "||".getBytes(UTF_8));
        assertThrows(TooLongFrameException.class, () -> multi.onMessage(null, input, output));
        assertFalse(output.hasMore());
    }
}
