package net.hasor.neta.channel.transport.udt;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UdtCongestionControlTest {
    @Test
    void opensWindowThenUsesFeedbackToSetWindowAndPacing() {
        var control = new UdtCongestionControl(100, 32, 1400, 0);
        assertEquals(16, control.window());
        control.onAck(16, 500, 1000, 20_000, 10_000_000);
        assertEquals(32, control.window());
        assertEquals(2_000_000, control.intervalNanos());
        control.onAck(1, 500, 1000, 20_000, 20_000_000);
        assertEquals(31, control.window());
        assertTrue(control.intervalNanos() < 2_000_000);
    }

    @Test
    void lossReducesRateAndTimeoutIsCountedOncePerRound() {
        var control = new UdtCongestionControl(Integer.MAX_VALUE, 32, 1400, 0);
        control.onAck(16, 500, 1000, 20_000, 10_000_000);
        control.onLoss(0, 4, 20_000);
        assertEquals(2_250_000, control.intervalNanos());
        control.onAck(1, 500, 1000, 20_000, 20_000_000);
        assertEquals(2_250_000, control.intervalNanos());
        control.onTimeout(20_000, 100_000_000, 200_000_000);
        assertEquals(4_500_000, control.intervalNanos());
        control.onTimeout(20_000, 100_000_000, 201_000_000);
        assertEquals(4_500_000, control.intervalNanos());
    }
}
