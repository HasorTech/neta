package net.hasor.neta.channel.transport.udt;
import java.util.concurrent.TimeUnit;

/** EXP timer driven by the time since the last valid peer packet. */
final class UdtExpiration {
    private static final long SYN_MICROS   = 10_000;
    private static final long MIN_INTERVAL = TimeUnit.MILLISECONDS.toNanos(500);
    private static final long MIN_IDLE     = TimeUnit.SECONDS.toNanos(3);
    private static final long MAX_IDLE     = TimeUnit.SECONDS.toNanos(30);
    private              long lastPeerPacket;
    private              long lastExpiration;
    private              int  rounds;
    private              int  customTimeoutMillis;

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

    boolean probeDue(long now, long rtt, long variance) {
        if (now - this.lastExpiration < interval(rtt, variance)) {
            return false;
        }
        this.lastExpiration = now;
        this.rounds++;
        return true;
    }

    int nextDelayMillis(long now, long rtt, long variance) {
        long untilIdleLimit = MAX_IDLE - (now - this.lastPeerPacket);
        long untilProbe = interval(rtt, variance) - (now - this.lastExpiration);
        long delay = Math.min(untilIdleLimit, untilProbe);
        return (int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(delay));
    }

    void setRetransmissionTimeoutMillis(int timeout) {
        this.customTimeoutMillis = timeout;
    }

    private long interval(long rtt, long variance) {
        if (this.customTimeoutMillis > 0)
            return TimeUnit.MILLISECONDS.toNanos(this.customTimeoutMillis);
        long base = Math.max(MIN_INTERVAL, TimeUnit.MICROSECONDS.toNanos(4 * rtt + variance + SYN_MICROS));
        return Math.min(MAX_IDLE, base) * (this.rounds + 1L);
    }
}
