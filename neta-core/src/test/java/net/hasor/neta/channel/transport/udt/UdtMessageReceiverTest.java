package net.hasor.neta.channel.transport.udt;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class UdtMessageReceiverTest {
    @Test
    void resolvesFragmentOrderAndIndependentMessageNumbersAcrossPacketWrap() throws Exception {
        var receiver = new UdtMessageReceiver(1400);
        var delivered = new ArrayList<List<Byte>>();
        UdtMessageReceiver.MessageDelivery deliver = (data, ordered) -> {
            var body = new ArrayList<Byte>();
            while (data.hasRemaining())
                body.add(data.get());
            delivered.add(body);
        };
        receiver.receive(0, UdtMessage.LAST | UdtMessage.ORDERED | 42, ByteBuffer.wrap(new byte[] { 2 }));
        receiver.receive(1, UdtMessage.FIRST | UdtMessage.LAST | 43, ByteBuffer.wrap(new byte[] { 3 }));
        receiver.drain(Integer.MAX_VALUE, () -> true, deliver);
        assertEquals(List.of(List.of((byte) 3)), delivered);

        receiver.receive(Integer.MAX_VALUE, UdtMessage.FIRST | UdtMessage.ORDERED | 42, ByteBuffer.wrap(new byte[] { 1 }));
        receiver.drain(2, () -> false, deliver);
        assertTrue(receiver.hasPendingDelivery(2));
        receiver.drain(2, () -> true, deliver);
        assertEquals(List.of(List.of((byte) 3), List.of((byte) 1, (byte) 2)), delivered);
        assertFalse(receiver.hasPendingDelivery(2));
    }

    @Test
    void delayedDropCannotDiscardReusedMessageNumberAfterPacketWrap() throws Exception {
        var receiver = new UdtMessageReceiver(1400);
        int message = 42;
        receiver.receive(0, UdtMessage.FIRST | UdtMessage.ORDERED | message, ByteBuffer.wrap(new byte[] { 1 }));
        receiver.drop(message, Integer.MAX_VALUE);
        receiver.receive(1, UdtMessage.LAST | UdtMessage.ORDERED | message, ByteBuffer.wrap(new byte[] { 2 }));

        var delivered = new ArrayList<List<Byte>>();
        receiver.drain(2, () -> true, (data, ordered) -> delivered.add(List.of(data.get(), data.get())));
        assertEquals(List.of(List.of((byte) 1, (byte) 2)), delivered);
    }
}
