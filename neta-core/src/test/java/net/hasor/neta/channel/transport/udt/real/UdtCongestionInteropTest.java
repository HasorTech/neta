package net.hasor.neta.channel.transport.udt.real;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.transport.udt.UdtCongestionContext;
import net.hasor.neta.channel.transport.udt.UdtCongestionController;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(45)
class UdtCongestionInteropTest {
    @Test
    void controllerReceivesLiveNativeTrafficAndLossEvents() throws Exception {
        var opened = new AtomicInteger();
        var closed = new AtomicInteger();
        var sent = new AtomicInteger();
        var received = new AtomicInteger();
        var acknowledged = new AtomicInteger();
        var retransmitted = new AtomicInteger();
        var lossEvents = new AtomicInteger();
        var config = new UdtSoConfig();
        config.setCongestionControllerFactory(() -> new UdtCongestionController() {
            @Override
            public void onConnect(UdtCongestionContext context) {
                assertEquals(1400, context.getMaximumPacketSize());
                context.setCongestionWindow(8);
                context.setSendIntervalNanos(400_000);
                context.setAckPacketInterval(2);
                context.setAckIntervalMillis(5);
                context.setRetransmissionTimeoutMillis(200);
                opened.incrementAndGet();
            }

            @Override
            public void onAcknowledge(UdtCongestionContext context, int nextExpected, int packetsAcknowledged) {
                assertTrue(context.getRoundTripTimeMicros() >= 0);
                acknowledged.addAndGet(packetsAcknowledged);
            }

            @Override
            public void onLoss(UdtCongestionContext context, int firstLostSequence) {
                lossEvents.incrementAndGet();
            }

            @Override
            public void onPacketSent(UdtCongestionContext context, int sequence, int payloadBytes, boolean retransmission) {
                if (retransmission) {
                    retransmitted.incrementAndGet();
                } else {
                    assertEquals(sequence, context.getLastSentSequence());
                    sent.incrementAndGet();
                }
            }

            @Override
            public void onPacketReceived(UdtCongestionContext context, int sequence, int payloadBytes) {
                received.incrementAndGet();
            }

            @Override
            public void onClose(UdtCongestionContext context) {
                closed.incrementAndGet();
            }
        });

        Udt4InteropTest.exchange(true, true, config, false);
        assertEquals(1, opened.get());
        assertEquals(1, closed.get());
        assertTrue(sent.get() > 0);
        assertEquals(sent.get(), acknowledged.get());
        assertTrue(received.get() > 0);
        assertTrue(retransmitted.get() > 0);
        assertTrue(lossEvents.get() > 0);
    }
}
