package net.hasor.neta.channel.transport.quic.datagram;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.quic.QuicDatagramMessage;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicDatagramMessageTest {
    @Test
    void priorityBoundsAndOwnership() {
        ByteBuf content = ByteBuf.wrap(new byte[] { 1, 2 });
        QuicDatagramMessage message = QuicDatagramMessage.of(content);
        assertSame(content, message.content());
        assertEquals(3, message.priority());
        assertThrows(IllegalArgumentException.class, () -> message.withPriority(-1));
        assertThrows(IllegalArgumentException.class, () -> message.withPriority(8));
        assertSame(message, message.withPriority(0));
        assertEquals(0, message.priority());
        message.release();
        assertTrue(content.isFree());
        message.release();
    }
}
