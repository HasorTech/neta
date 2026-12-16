package net.hasor.neta.channel.transport.udt;
import java.util.concurrent.TimeUnit;

/** EXP timer driven by the time since the last valid peer packet. */
final class UdtExpiration {
    private static final long MIN_INTERVAL = TimeUnit.MILLISECONDS.toNanos(500);
    private static final long MIN_IDLE     = TimeUnit.SECONDS.toNanos(3);
    private static final long MAX_IDLE     = TimeUnit.SECONDS.toNanos(30);
    private              long lastPeerPacket;
    private              long lastExpiration;
    private              int  rounds;

    UdtExpiration(long now) {
        received(now);
    }

    void received(long now) {
        this.lastPeerPacket = now;
        this.lastExpiration = now;
        this.rounds = 0;
    }

    boolean expired(long now) {
        long idle = now - this.lastPeerPacket;
        return idle >= MAX_IDLE || (this.rounds >= 16 && idle >= MIN_IDLE);
    }

    boolean probeDue(long now, UdtSendWindow window) {
        if (now - this.lastExpiration < interval(window)) {
            return false;
        }

        this.lastExpiration = now;
        this.rounds++;
        return true;
    }

    int nextDelayMillis(long now, UdtSendWindow window) {
        long untilIdleLimit = MAX_IDLE - (now - this.lastPeerPacket);
        long untilProbe = interval(window) - (now - this.lastExpiration);
        long delay = Math.min(untilIdleLimit, untilProbe);
        return (int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(delay));
    }

    private long interval(UdtSendWindow window) {
        int timeout = window.customTimeoutMillis();
        if (timeout > 0) {
            return TimeUnit.MILLISECONDS.toNanos(timeout);
        }

        long micros = 4 * window.rttMicros() + window.varianceMicros() + UdtCongestionControl.SYN_MICROS;
        long base = Math.max(MIN_INTERVAL, TimeUnit.MICROSECONDS.toNanos(micros));
        return Math.min(MAX_IDLE, base) * (this.rounds + 1L);
    }
}