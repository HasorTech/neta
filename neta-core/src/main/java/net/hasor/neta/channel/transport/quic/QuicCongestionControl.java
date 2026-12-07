/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import net.hasor.cobble.logging.Logger;

/**
 * NewReno congestion controller implemented according to RFC 9002 Section 7.
 * <p>Covers slow start, congestion avoidance, and recovery.
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicCongestionControl {
    /** Start with the QUIC base path size until a larger UDP payload is validated. */
    static final         long   MAX_DATAGRAM_SIZE  = QuicPathValidator.MIN_PATH_DATAGRAM;
    static final         long   MINIMUM_WINDOW     = 2 * MAX_DATAGRAM_SIZE;
    /** RFC 9002 §7.2 caps the ten-datagram initial window. */
    static final         long   INITIAL_WINDOW     = Math.min(10 * MAX_DATAGRAM_SIZE, Math.max(14_720L, MINIMUM_WINDOW));
    private static final Logger logger             = Logger.getLogger(QuicCongestionControl.class);
    /** Current congestion window in bytes. */
    private              long   cwnd               = INITIAL_WINDOW;
    private              long   maxDatagramSize    = MAX_DATAGRAM_SIZE;
    // Remainder of (maximum datagram size * acknowledged bytes) after division by cwnd.
    private              long   additiveRemainder;
    /** Current slow-start threshold in bytes. */
    private              long   ssthresh           = Long.MAX_VALUE;
    /** Current congestion-control state. */
    private              State  state              = State.SLOW_START;
    /** Last connection-wide send ordinal at the most recent congestion event. */
    private              long   recoveryStartOrder = -1;

    /**
     * Determines whether more data can still be sent based on the current bytes in flight.
     */
    synchronized boolean canSend(long bytesInFlight) {
        return bytesInFlight < this.cwnd;
    }

    /**
     * Returns the current congestion window size.
     */
    synchronized long getCwnd() {
        return this.cwnd;
    }

    /**
     * Returns the current slow-start threshold.
     */
    synchronized long getSsthresh() {
        return this.ssthresh;
    }

    /**
     * Returns the current congestion-control state.
     */
    synchronized State getState() {
        return this.state;
    }

    /**
     * Updates the congestion window after acknowledgments are received.
     * <p>A late ACK for a previously lost packet carries zero bytes of growth credit.
     */
    synchronized void onPacketsAcked(long ackedBytes, long sendOrder, boolean windowLimited) {
        if (sendOrder <= this.recoveryStartOrder) {
            return;
        }

        if (this.state == State.RECOVERY) {
            this.state = State.CONGESTION_AVOIDANCE;
            logger.info("Exiting recovery at send order=" + sendOrder + ", cwnd=" + this.cwnd);
        }

        if (!windowLimited || ackedBytes <= 0) {
            return;
        }

        if (this.state == State.SLOW_START) {
            // RFC 9002 §7.3.1: grow cwnd by the acknowledged byte count.
            this.cwnd += ackedBytes;
            if (this.cwnd >= this.ssthresh) {
                this.state = State.CONGESTION_AVOIDANCE;
                logger.info("Entering congestion avoidance, cwnd=" + this.cwnd + ", ssthresh=" + this.ssthresh);
            }
        } else {
            // Congestion avoidance (RFC 9002 §7.3.3): additive increase.
            long credit = this.additiveRemainder + this.maxDatagramSize * ackedBytes;
            this.additiveRemainder = credit % this.cwnd;
            this.cwnd += credit / this.cwnd;
        }
    }

    /**
     * Called when packet loss is detected.
     * <p>Enters recovery, halves cwnd, and sets a new ssthresh.
     */
    synchronized void onCongestionEvent(long lostSendOrder, long lastSendOrder) {
        if (lostSendOrder <= this.recoveryStartOrder || this.state == State.RECOVERY) {
            return;
        }

        // RFC 9002 §7.3.2: enter recovery.
        this.additiveRemainder = 0;
        this.recoveryStartOrder = lastSendOrder;
        this.ssthresh = this.cwnd / 2;
        this.cwnd = Math.min(this.cwnd, Math.max(this.ssthresh, 2 * this.maxDatagramSize));
        this.state = State.RECOVERY;
        logger.info("Congestion event at send order=" + lostSendOrder + ", cwnd=" + this.cwnd + ", ssthresh=" + this.ssthresh);
    }

    /**
     * Called when persistent congestion is detected.
     * <p>Resets cwnd to the minimum window.
     */
    synchronized void onPersistentCongestion() {
        this.additiveRemainder = 0;
        this.cwnd = Math.min(this.cwnd, 2 * this.maxDatagramSize);
        this.recoveryStartOrder = -1;
        this.state = this.cwnd < this.ssthresh ? State.SLOW_START : State.CONGESTION_AVOIDANCE;
        logger.info("Persistent congestion detected, cwnd reset to " + this.cwnd);
    }

    synchronized void updateMaxDatagramSize(int size) {
        if (this.maxDatagramSize != size) {
            this.maxDatagramSize = size;
            this.additiveRemainder = 0;
            // A path size change never increases a live byte window (RFC 8899 §3).
        }
    }

    /**
     * Resets the congestion controller state.
     * <p>For example, this can be used when estimation needs to restart after connection migration.
     */
    synchronized void reset() {
        this.additiveRemainder = 0;
        this.cwnd = getInitialWindow();
        this.ssthresh = Long.MAX_VALUE;
        this.state = State.SLOW_START;
        this.recoveryStartOrder = -1;
    }

    synchronized long getInitialWindow() {
        return Math.min(10 * this.maxDatagramSize, Math.max(14_720L, 2 * this.maxDatagramSize));
    }

    /**
     * Congestion-control state.
     */
    enum State {
        SLOW_START,
        CONGESTION_AVOIDANCE,
        RECOVERY
    }
}
