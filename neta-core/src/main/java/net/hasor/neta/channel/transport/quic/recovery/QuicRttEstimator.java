/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.recovery;

/** RTT estimates and RTT-dependent timer calculations for the active path. */
public final class QuicRttEstimator {
    public static final  long    INITIAL_RTT           = 333;
    /** RFC 9002 §6.1.2: time reordering threshold factor, set to 9/8 of the maximum RTT. */
    private static final double  TIME_THRESHOLD_FACTOR = 9.0 / 8.0;
    private              boolean hasRttSample;
    /** Smoothed RTT in milliseconds. */
    private              double  smoothedRtt           = INITIAL_RTT; // Initial estimate is 333 ms (RFC 9002 §6.2.2)
    /** RTT variation in milliseconds. */
    private              double  rttVar                = INITIAL_RTT / 2.0; // Initial RTTVAR = SRTT / 2
    /** Minimum RTT observed so far, in milliseconds. */
    private              long    minRtt                = Long.MAX_VALUE;
    /** Latest RTT sample in milliseconds. */
    private              long    latestRtt             = 0;

    public void reset() {
        this.hasRttSample = false;
        this.smoothedRtt = INITIAL_RTT;
        this.rttVar = INITIAL_RTT / 2.0;
        this.minRtt = Long.MAX_VALUE;
        this.latestRtt = 0;
    }

    public double getSmoothedRtt() {
        return this.smoothedRtt;
    }

    public long getMinRtt() {
        return this.minRtt == Long.MAX_VALUE ? (long) this.smoothedRtt : this.minRtt;
    }

    public long getRttVar() {
        return (long) this.rttVar;
    }

    public boolean hasSample() {
        return this.hasRttSample;
    }

    public void resetMinimumToLatestSample() {
        this.minRtt = this.latestRtt;
    }

    public long lossDelayMillis() {
        return Math.max(1, (long) Math.ceil(Math.max(this.latestRtt, this.smoothedRtt) * TIME_THRESHOLD_FACTOR));
    }

    public double probeTimeoutMillis() {
        return this.smoothedRtt + Math.max(4 * this.rttVar, 1);
    }

    /**
     * Updates the smoothed RTT and RTT variation according to RFC 9002 Section 5.3.
     */
    public void recordSample(long rttSample, long delayMicros) {
        this.latestRtt = rttSample;
        if (rttSample < this.minRtt) {
            this.minRtt = rttSample;
        }

        // RFC 9002 §5.3: initialize directly on the first sample.
        if (!this.hasRttSample) {
            this.hasRttSample = true;
            this.smoothedRtt = rttSample;
            this.rttVar = rttSample / 2.0;
        } else {
            long delayMillis = delayMicros / 1000;
            long margin = rttSample - this.minRtt;
            boolean aboveMinimum = delayMillis < margin || delayMillis == margin && delayMicros % 1000 == 0;
            double adjustedRtt = aboveMinimum ? rttSample - delayMicros / 1000.0 : rttSample;
            this.rttVar = (3 * this.rttVar + Math.abs(this.smoothedRtt - adjustedRtt)) / 4;
            this.smoothedRtt = (7 * this.smoothedRtt + adjustedRtt) / 8;
        }
    }
}
