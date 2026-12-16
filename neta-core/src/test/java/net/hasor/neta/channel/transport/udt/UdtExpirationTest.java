package net.hasor.neta.channel.transport.udt;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class UdtExpirationTest {
    @Test
    void probesBackOffAndValidTrafficRestartsTheTimer() {
        long start = Long.MAX_VALUE - ms(10);
        var timer = new UdtExpiration(start);
        var window = new UdtSendWindow(10, 16, 1400, start);
        assertEquals(500, timer.nextDelayMillis(start, window));
        assertFalse(timer.probeDue(start + ms(499), window));
        assertTrue(timer.probeDue(start + ms(500), window));
        assertFalse(timer.probeDue(start + ms(1499), window));
        assertTrue(timer.probeDue(start + ms(1500), window));
        timer.received(start + ms(1750));
        assertEquals(500, timer.nextDelayMillis(start + ms(1750), window));
        assertFalse(timer.expired(start + ms(31_749)));
        assertTrue(timer.expired(start + ms(31_750)));
    }

    @Test
    void expirationHasAnAbsoluteCapEvenWhenRttIsHigh() throws Exception {
        // Two late ACKs drive the RTT-derived probe interval above the 30 s idle limit.
        var window = new UdtSendWindow(10, 16, 1400, -ms(24_000));
        window.send(new byte[2], 1, -ms(24_000), (sequence, payload, offset, size) -> true);
        window.acknowledge(11, 16, 1, 0, 0, 0);
        window.acknowledge(12, 16, 2, 0, 0, 0);

        var timer = new UdtExpiration(0);
        assertEquals(30_000, timer.nextDelayMillis(0, window));
        assertFalse(timer.expired(ms(29_999)));
        assertTrue(timer.expired(ms(30_000)));
    }

    @Test
    void applicationRetransmissionTimeoutAlsoControlsExpRecovery() {
        var timer = new UdtExpiration(0);
        var window = new UdtSendWindow(10, 16, 1400, 0, new UdtCongestionController() {
            @Override
            public void onConnect(UdtCongestionContext context) {
                context.setRetransmissionTimeoutMillis(1200);
            }

            @Override
            public void onAcknowledge(UdtCongestionContext context, int nextExpected, int packetsAcknowledged) {
                context.setRetransmissionTimeoutMillis(0);
            }
        });
        window.connected();
        assertFalse(timer.probeDue(ms(1199), window));
        assertTrue(timer.probeDue(ms(1200), window));
        assertEquals(1200, timer.nextDelayMillis(ms(1200), window));
        assertTrue(timer.probeDue(ms(2400), window));

        window.acknowledge(10, 16, 1, 0, 0, ms(2400));
        timer.received(ms(2400));
        assertEquals(500, timer.nextDelayMillis(ms(2400), window));
    }

    private static long ms(long value) {
        return TimeUnit.MILLISECONDS.toNanos(value);
    }
}
