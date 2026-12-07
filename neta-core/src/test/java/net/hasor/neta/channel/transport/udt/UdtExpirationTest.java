package net.hasor.neta.channel.transport.udt;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class UdtExpirationTest {
    @Test
    void probesBackOffAndValidTrafficRestartsTheTimer() {
        long start = Long.MAX_VALUE - ms(10);
        var timer = new UdtExpiration(start);
        assertEquals(500, timer.nextDelayMillis(start, 20_000, 5_000));
        assertFalse(timer.probeDue(start + ms(499), 20_000, 5_000));
        assertTrue(timer.probeDue(start + ms(500), 20_000, 5_000));
        assertFalse(timer.probeDue(start + ms(1499), 20_000, 5_000));
        assertTrue(timer.probeDue(start + ms(1500), 20_000, 5_000));
        timer.received(start + ms(1750));
        assertEquals(500, timer.nextDelayMillis(start + ms(1750), 20_000, 5_000));
        assertFalse(timer.expired(start + ms(31_749)));
        assertTrue(timer.expired(start + ms(31_750)));
    }

    @Test
    void expirationHasAnAbsoluteCapEvenWhenRttIsHigh() {
        var timer = new UdtExpiration(0);
        assertEquals(30_000, timer.nextDelayMillis(0, 10_000_000, 100_000));
        assertFalse(timer.expired(ms(29_999)));
        assertTrue(timer.expired(ms(30_000)));
    }

    @Test
    void applicationRetransmissionTimeoutAlsoControlsExpRecovery() {
        var timer = new UdtExpiration(0);
        timer.setRetransmissionTimeoutMillis(1200);
        assertFalse(timer.probeDue(ms(1199), 20_000, 5_000));
        assertTrue(timer.probeDue(ms(1200), 20_000, 5_000));
        assertEquals(1200, timer.nextDelayMillis(ms(1200), 20_000, 5_000));
        assertTrue(timer.probeDue(ms(2400), 20_000, 5_000));
    }

    private static long ms(long value) {
        return TimeUnit.MILLISECONDS.toNanos(value);
    }
}
