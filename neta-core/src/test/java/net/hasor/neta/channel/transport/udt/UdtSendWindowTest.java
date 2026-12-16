package net.hasor.neta.channel.transport.udt;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

class UdtSendWindowTest {
    @Test
    void cumulativeAckAdvancesWrappedWindowAndUpdatesPeerCredit() throws Exception {
        var window = new UdtSendWindow(Integer.MAX_VALUE - 1, 3, 1400, 0);
        var seen = new ArrayList<Integer>();
        var data = new byte[6];
        UdtSendWindow.PacketWriter writer = (sequence, payload, offset, size) -> seen.add(sequence);
        assertEquals(0, window.send(data, 1, 0, writer));
        assertEquals(List.of(Integer.MAX_VALUE - 1, Integer.MAX_VALUE, 0), seen);

        window.acknowledge(2, 99, 9, 0, 0, 1); // Acknowledges unsent data.
        assertEquals(0, window.send(data, 1, 1, writer));
        assertEquals(3, seen.size());

        window.acknowledge(1, 1, 1, 0, 0, 2);
        assertEquals(0, window.send(data, 1, 2, writer));
        assertEquals(1, seen.get(3));

        window.acknowledge(2, 2, 2, 0, 0, 3);
        window.acknowledge(2, 0, 1, 0, 0, 3); // A delayed full ACK cannot close the reopened window.
        assertEquals(0, window.send(data, 1, 3, writer));
        assertEquals(List.of(2, 3), seen.subList(4, 6));
        window.acknowledge(4, 2, 3, 0, 0, 4);
        assertEquals(data.length, window.send(data, 1, 4, writer));
    }

    @Test
    void lossRangesRetransmitOnlyPacketsStillInFlight() throws Exception {
        var window = new UdtSendWindow(10, 5, 1400, 0);
        var seen = new ArrayList<Integer>();
        var data = new byte[5];
        UdtSendWindow.PacketWriter writer = (sequence, payload, offset, size) -> seen.add(sequence);
        window.send(data, 1, 0, writer);
        window.acknowledge(11, 5, 1, 0, 0, 1);
        ByteBuffer report = ByteBuffer.allocate(12).putInt(10 | Integer.MIN_VALUE).putInt(12).putInt(14).flip();
        window.reportLoss(report);
        seen.clear();
        for (long now = 20_000_000; now <= 60_000_000; now += 20_000_000) {
            window.send(data, 1, now, writer);
        }
        assertEquals(List.of(11, 12, 14), seen);
    }

    @Test
    void pacesDataButSendsTheMeasurementPairTogether() throws Exception {
        var window = new UdtSendWindow(0, 16, 1400, 0);
        var seen = new ArrayList<Integer>();
        var data = new byte[20];
        UdtSendWindow.PacketWriter writer = (sequence, payload, offset, size) -> seen.add(sequence);
        window.send(data, 1, 0, writer);
        window.acknowledge(16, 16, 1, 500, 1000, 10_000_000);
        seen.clear();

        window.send(data, 1, 20_000_000, writer);
        window.send(data, 1, 21_000_000, writer);
        assertEquals(List.of(16, 17), seen);
        window.send(data, 1, 22_000_000, writer);
        assertEquals(List.of(16, 17, 18), seen);
    }

    @Test
    void expirationRetriesAbandonmentAndReservesOneSequenceForAnAcknowledgedPrefix() throws Exception {
        var window = new UdtSendWindow(Integer.MAX_VALUE, 1, 1400, 0);
        var sent = new ArrayList<Integer>();
        var drops = new ArrayList<List<Integer>>();
        var data = new byte[2];
        UdtSendWindow.PacketWriter writer = (sequence, payload, offset, size) -> sent.add(sequence);
        UdtSendWindow.DropWriter drop = (first, last) -> drops.add(List.of(first, last));
        window.send(data, 1, 0, writer);
        window.acknowledge(0, 1, 1, 0, 0, 1);
        assertEquals(0, window.expireMessage(data.length, 1, 10_000, drop));
        assertEquals(0, window.expireMessage(data.length, 1, 200_000_000, drop));
        assertEquals(List.of(List.of(Integer.MAX_VALUE, 0), List.of(Integer.MAX_VALUE, 0)), drops);
        assertEquals(List.of(Integer.MAX_VALUE), sent);
        window.acknowledge(1, 1, 2, 0, 0, 200_000_001);
        assertEquals(-1, window.expireMessage(data.length, 1, 200_000_002, drop));

        assertEquals(-1, window.expireMessage(1, 1, 200_000_003, drop));
        assertEquals(2, drops.size());
        window.send(new byte[1], 1, 200_000_004, writer);
        assertEquals(List.of(Integer.MAX_VALUE, 1), sent);
    }

    @Test
    void stableRttStillAllowsOneFeedbackIntervalBeforeRetransmission() throws Exception {
        var window = new UdtSendWindow(1, 1, 1400, 0);
        var sent = new ArrayList<Integer>();
        UdtSendWindow.PacketWriter writer = (sequence, payload, offset, size) -> sent.add(sequence);
        byte[] data = new byte[1];

        // Repeated 188 ms samples drive the measured jitter close to zero.
        long now = 0;
        for (int sequence = 1; sequence <= 96; sequence++) {
            window.send(data, 1, now, writer);
            now += 188_000_000;
            window.acknowledge(sequence + 1, 1, sequence, 100, 100, now);
            assertEquals(1, window.send(data, 1, now, writer));
        }

        // An ACK can arrive on the next feedback tick. A missing ACK still triggers a retry.
        sent.clear();
        window.send(data, 1, now, writer);
        window.send(data, 1, now + 195_000_000, writer);
        assertEquals(List.of(97), sent);
        window.send(data, 1, now + 199_000_000, writer);
        assertEquals(List.of(97, 97), sent);
    }

    @Test
    void multipleOverdueSegmentsOnlyBackOffOncePerRound() throws Exception {
        var window = new UdtSendWindow(10, 16, 1400, 0);
        var sent = new ArrayList<Integer>();
        UdtSendWindow.PacketWriter writer = (sequence, payload, offset, size) -> sent.add(sequence);
        byte[] data = new byte[2];
        window.send(data, 1, 0, writer);

        // The initial timeout includes one feedback tick (100 + 4 * 50 + 10 ms).
        window.send(data, 1, 309_000_000, writer);
        assertEquals(List.of(10, 11), sent);

        // Both segments time out together. Only the first doubles the initial 6.875 ms interval.
        window.send(data, 1, 310_000_000, writer);
        assertEquals(13_750_000, window.delayNanos(310_000_000));
        window.onExpiration(311_000_000);
        assertEquals(12_750_000, window.delayNanos(311_000_000));
        window.onExpiration(620_000_000);
        window.send(data, 1, 620_000_000, writer);
        assertEquals(27_500_000, window.delayNanos(620_000_000));
    }

    @Test
    void customControllerCapsTheWindowAndSchedulesItsOwnRetransmission() throws Exception {
        class Controller implements UdtCongestionController {
            private int timeouts;

            @Override
            public void onConnect(UdtCongestionContext context) {
                context.setCongestionWindow(2);
                context.setSendIntervalNanos(10_000_000);
                context.setRetransmissionTimeoutMillis(40);
            }

            @Override
            public void onTimeout(UdtCongestionContext context) {
                this.timeouts++;
            }
        }
        var controller = new Controller();
        var window = new UdtSendWindow(20, 100, 1400, 0, controller);
        window.connected();
        var sent = new ArrayList<Integer>();
        var data = new byte[3];
        UdtSendWindow.PacketWriter writer = (sequence, payload, offset, size) -> sent.add(sequence);
        window.send(data, 1, 0, writer);
        window.send(data, 1, 9_000_000, writer);
        assertEquals(List.of(20), sent);
        window.send(data, 1, 10_000_000, writer);
        window.send(data, 1, 39_000_000, writer);
        assertEquals(List.of(20, 21), sent);
        assertEquals(0, controller.timeouts);
        window.send(data, 1, 40_000_000, writer);
        assertEquals(List.of(20, 21, 20), sent);
        assertEquals(1, controller.timeouts);
        window.onExpiration(41_000_000);
        assertEquals(1, controller.timeouts);
        window.onExpiration(80_000_000);
        assertEquals(2, controller.timeouts);
    }
}
