package net.hasor.neta.channel.transport.udt;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class UdtReceiveWindowTest {
    @Test
    void reportsWrappedGapsAndReleasesCreditAfterInOrderDelivery() {
        var window = new UdtReceiveWindow(Integer.MAX_VALUE);
        var delivered = new ArrayList<Byte>();
        java.util.function.Consumer<ByteBuffer> read = data -> delivered.add(data.get());
        assertTrue(window.accept(1, ByteBuffer.wrap(new byte[] { 3 }), 1, () -> true, read));
        assertEquals(UdtReceiveWindow.CAPACITY - 1, window.credit());
        assertArrayEquals(new int[] { -1, 0 }, window.lossReport(2));
        assertFalse(window.nakDue(3));
        assertTrue(window.nakDue(300_000_002));
        assertFalse(window.accept(Integer.MAX_VALUE, ByteBuffer.wrap(new byte[] { 1 }), 4, () -> true, read));
        assertFalse(window.accept(0, ByteBuffer.wrap(new byte[] { 2 }), 5, () -> true, read));
        assertEquals(List.of((byte) 1, (byte) 2, (byte) 3), delivered);
        assertEquals(UdtReceiveWindow.CAPACITY, window.credit());
        assertFalse(window.nakDue(1_000_000_000));
    }

    @Test
    void onlyKnownAck2StopsAckRetriesAndSamplesRtt() {
        var window = new UdtReceiveWindow(10);
        window.accept(10, ByteBuffer.allocate(1), 1, () -> true, ignored -> {
        });
        assertTrue(window.ackDue(10_000_000));
        int serial = window.recordAck(10_000_000);
        assertFalse(window.ackDue(20_000_000));
        window.acknowledgeAck(serial + 1, 22_000_000);
        assertTrue(window.ackDue(210_000_000));
        window.acknowledgeAck(serial, 30_000_000);
        assertFalse(window.needsFeedback());
        assertEquals(90_000, window.ackFields()[1]);
    }

    @Test
    void estimatesArrivalRateAndPacketPairCapacity() {
        var window = new UdtReceiveWindow(0);
        for (int i = 0; i < 150; ++i) {
            window.accept(i, ByteBuffer.allocate(1), i * 2_000_000L, () -> true, ignored -> {
            });
        }
        assertEquals(500, window.ackFields()[4]);
        assertEquals(500, window.ackFields()[5]);
    }

    @Test
    void retainsAcceptedBytesWhileApplicationIsBlockedAndRefreshesCredit() {
        var window = new UdtReceiveWindow(0);
        var delivered = new ArrayList<Byte>();
        java.util.function.Consumer<ByteBuffer> read = data -> delivered.add(data.get());
        for (int i = 0; i <= UdtReceiveWindow.CAPACITY; i++) {
            window.accept(i, ByteBuffer.wrap(new byte[] { (byte) i }), i, () -> false, read);
        }
        assertEquals(0, window.credit());
        assertEquals(UdtReceiveWindow.CAPACITY, window.expected());
        assertTrue(delivered.isEmpty());

        int zeroCredit = window.recordAck(1000);
        window.acknowledgeAck(zeroCredit, 2000);
        assertFalse(window.needsFeedback());
        window.drain(() -> true, read);
        assertEquals(UdtReceiveWindow.CAPACITY, delivered.size());
        assertEquals(UdtReceiveWindow.CAPACITY, window.credit());
        assertTrue(window.ackDue(3000));
    }

    @Test
    void newGapsHaveIndependentFeedbackDeadlines() {
        var window = new UdtReceiveWindow(100);
        window.accept(101, ByteBuffer.allocate(0), 1, () -> true, ignored -> {
        });
        assertArrayEquals(new int[] { 100 }, window.lossReport(1));
        window.accept(104, ByteBuffer.allocate(0), 100_000_000, () -> true, ignored -> {
        });
        assertArrayEquals(new int[] { Integer.MIN_VALUE | 102, 103 }, window.lossReport(100_000_000));
        assertFalse(window.nakDue(299_999_999));
        assertArrayEquals(new int[] { 100 }, window.lossReport(300_000_001));
        assertArrayEquals(new int[] { Integer.MIN_VALUE | 102, 103 }, window.lossReport(400_000_000));
    }
}
