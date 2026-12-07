package net.hasor.neta.channel.transport.udt;

/** Metrics and settings for a single UDT connection. Controllers access it during callbacks. */
public final class UdtCongestionContext {
    private final int  maximumPacketSize;
    private       int  lastSentSequence;
    private       long roundTripTimeMicros = 100_000;
    private       int  arrivalRate;
    private       int  estimatedBandwidth;
    private       int  congestionWindow    = 16;
    private       long sendIntervalNanos;
    private       int  ackPacketInterval;
    private       int  ackIntervalMillis   = 10;
    private       int  retransmissionTimeoutMillis;

    UdtCongestionContext(int maximumPacketSize, int initialSequence) {
        this.maximumPacketSize = maximumPacketSize;
        this.lastSentSequence = (initialSequence - 1) & Integer.MAX_VALUE;
    }

    public int getMaximumPacketSize() {
        return this.maximumPacketSize;
    }

    public int getLastSentSequence() {
        return this.lastSentSequence;
    }

    public long getRoundTripTimeMicros() {
        return this.roundTripTimeMicros;
    }

    /** Returns the estimated packet arrival rate at the peer, in packets per second. */
    public int getArrivalRate() {
        return this.arrivalRate;
    }

    /** Returns the estimated link capacity, in packets per second. */
    public int getEstimatedBandwidth() {
        return this.estimatedBandwidth;
    }

    public int getCongestionWindow() {
        return this.congestionWindow;
    }

    public void setCongestionWindow(int packets) {
        if (packets <= 0)
            throw new IllegalArgumentException("The UDT congestion window must be positive");
        this.congestionWindow = packets;
    }

    public long getSendIntervalNanos() {
        return this.sendIntervalNanos;
    }

    public void setSendIntervalNanos(long interval) {
        if (interval < 0)
            throw new IllegalArgumentException("The UDT send interval cannot be negative");
        this.sendIntervalNanos = interval;
    }

    public int getAckPacketInterval() {
        return this.ackPacketInterval;
    }

    /** Zero disables packet-count ACKs. Timed ACKs remain enabled. */
    public void setAckPacketInterval(int packets) {
        if (packets < 0)
            throw new IllegalArgumentException("The UDT ACK packet interval cannot be negative");
        this.ackPacketInterval = packets;
    }

    public int getAckIntervalMillis() {
        return this.ackIntervalMillis;
    }

    public void setAckIntervalMillis(int interval) {
        if (interval < 1 || interval > 10)
            throw new IllegalArgumentException("The UDT ACK timer must be between 1 and 10 ms");
        this.ackIntervalMillis = interval;
    }

    public int getRetransmissionTimeoutMillis() {
        return this.retransmissionTimeoutMillis;
    }

    /** Zero restores the RTT-derived retransmission timeout. */
    public void setRetransmissionTimeoutMillis(int timeout) {
        if (timeout < 0)
            throw new IllegalArgumentException("The UDT retransmission timeout cannot be negative");
        this.retransmissionTimeoutMillis = timeout;
    }

    void acknowledged(long rtt, int rate, int bandwidth) {
        this.roundTripTimeMicros = rtt;
        if (rate > 0)
            this.arrivalRate = smooth(this.arrivalRate, rate);
        if (bandwidth > 0)
            this.estimatedBandwidth = smooth(this.estimatedBandwidth, bandwidth);
    }

    void sent(int sequence) {
        this.lastSentSequence = sequence;
    }

    private static int smooth(int previous, int sample) {
        return previous == 0 ? sample : (int) ((7L * previous + sample) / 8);
    }
}
