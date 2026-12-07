package net.hasor.neta.channel.transport.udt;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/** Default UDT congestion window and sending period (draft §7.2). */
final class UdtCongestionControl {
    private static final int     SYN_MICROS         = 10_000;
    private static final int     INITIAL_WINDOW     = 16;
    private static final int     SEQUENCE_MASK      = Integer.MAX_VALUE;
    //
    private final        int     maximumWindow;
    private final        int     packetSize;
    private              int     window             = INITIAL_WINDOW;
    private              double  periodMicros;
    private              boolean slowStart          = true;
    private              boolean lossSinceAck;
    private              int     arrivalRate;
    private              int     bandwidth;
    private              int     pendingAcks;
    private              int     lastDecreaseSequence;
    private              int     averageLossReports = 1;
    private              int     lossReports;
    private              int     decreases;
    private              int     nextDecrease       = 1;
    private              long    lastUpdate;
    private              long    lastTimeout;
    private              boolean timeoutSeen;

    UdtCongestionControl(int initialSequence, int maximumWindow, int packetSize, long now) {
        this.maximumWindow = Math.max(INITIAL_WINDOW, maximumWindow);
        this.packetSize = packetSize;
        this.lastDecreaseSequence = (initialSequence - 1) & SEQUENCE_MASK;
        this.lastUpdate = now;
    }

    int window() {
        return this.window;
    }

    long intervalNanos() {
        return (long) (this.periodMicros * 1000);
    }

    void onAck(int acknowledged, int rate, int capacity, long rtt, long now) {
        if (rate > 0)
            this.arrivalRate = smooth(this.arrivalRate, rate);
        if (capacity > 0)
            this.bandwidth = smooth(this.bandwidth, capacity);
        this.pendingAcks += acknowledged;
        if (this.pendingAcks == 0 || now - this.lastUpdate < TimeUnit.MICROSECONDS.toNanos(SYN_MICROS)) {
            return;
        }

        this.lastUpdate = now;
        int newlyAcknowledged = this.pendingAcks;
        this.pendingAcks = 0;
        if (this.slowStart) {
            long grown = (long) this.window + newlyAcknowledged;
            this.window = (int) Math.min(grown, this.maximumWindow);
            if (grown >= this.maximumWindow) {
                endSlowStart(rtt);
            }
            return;
        }

        if (this.arrivalRate > 0) {
            long estimated = (long) this.arrivalRate * (rtt + SYN_MICROS) / 1_000_000 + INITIAL_WINDOW;
            this.window = (int) Math.min(estimated, this.maximumWindow);
        }
        if (this.lossSinceAck) {
            this.lossSinceAck = false;
            return;
        }

        double available = this.bandwidth - 1_000_000 / this.periodMicros;
        double increase = 1.0 / this.packetSize;
        if (available > 0) {
            double scale = Math.pow(10, Math.ceil(Math.log10(available * this.packetSize * 8)));
            increase = Math.max(increase, scale * 0.0000015 / this.packetSize);
        }
        this.periodMicros = Math.max(1, this.periodMicros * SYN_MICROS / (this.periodMicros * increase + SYN_MICROS));
    }

    void onLoss(int firstLost, int lastSent, long rtt) {
        if (this.slowStart) {
            endSlowStart(rtt);
        }
        this.lossSinceAck = true;
        int distance = (firstLost - this.lastDecreaseSequence) & SEQUENCE_MASK;
        if (distance > 0 && distance < 1 << 30) {
            this.averageLossReports = (int) ((7L * this.averageLossReports + this.lossReports + 7) / 8);
            this.lossReports = 1;
            this.decreases = 1;
            this.nextDecrease = ThreadLocalRandom.current().nextInt(Math.max(1, this.averageLossReports)) + 1;
            decreaseRate(lastSent);
        } else if (++this.lossReports >= ((long) this.decreases + 1) * this.nextDecrease && this.decreases < 5) {
            this.decreases++;
            decreaseRate(lastSent);
        }
    }

    void onTimeout(long rtt, long interval, long now) {
        if (this.timeoutSeen && now - this.lastTimeout < interval)
            return;
        this.lastTimeout = now;
        this.timeoutSeen = true;
        if (this.slowStart)
            endSlowStart(rtt);
        this.lossSinceAck = true;
        this.periodMicros = Math.min(1_000_000, this.periodMicros * 2);
    }

    private void decreaseRate(int lastSent) {
        this.lastDecreaseSequence = lastSent;
        this.periodMicros = Math.min(1_000_000, Math.ceil(this.periodMicros * 1.125));
    }

    private void endSlowStart(long rtt) {
        this.slowStart = false;
        this.periodMicros = this.arrivalRate > 0 ? 1_000_000.0 / this.arrivalRate : (double) (rtt + SYN_MICROS) / this.window;
        this.periodMicros = Math.max(1, Math.min(1_000_000, this.periodMicros));
    }

    private static int smooth(int previous, int sample) {
        return previous == 0 ? sample : (int) ((7L * previous + sample) / 8);
    }
}
