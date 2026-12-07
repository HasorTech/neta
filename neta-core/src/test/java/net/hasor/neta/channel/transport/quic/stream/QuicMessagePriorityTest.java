/*
 * Copyright 2008-2009 the original author or authors.
 */
package net.hasor.neta.channel.transport.quic.stream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicMessagePriorityTest {
    @Test
    void rejectsPrioritiesOutsideTheSupportedRangeAndResetsRecycledMessages() {
        QuicMessage message = QuicMessage.of(0, ByteBuf.wrap(new byte[] { 1 }));
        try {
            assertEquals(3, message.priority());
            assertThrows(IllegalArgumentException.class, () -> message.withPriority(-1));
            assertThrows(IllegalArgumentException.class, () -> message.withPriority(8));
            assertSame(message, message.withPriority(0));
            assertEquals(0, message.priority());
        } finally {
            message.release();
        }
        QuicMessage reused = QuicMessage.of(4, ByteBuf.wrap(new byte[] { 2 }));
        try {
            assertEquals(3, reused.priority());
        } finally {
            reused.release();
        }
    }
}
