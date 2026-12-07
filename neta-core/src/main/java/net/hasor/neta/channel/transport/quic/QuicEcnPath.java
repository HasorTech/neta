/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;

/** Outgoing ECT(0) validation for the application packet number space (RFC 9000 §13.4.2). */
final class QuicEcnPath {
    private boolean capable;
    private boolean disabled;
    private boolean trialSent;
    private long    sent;
    private long    ect0;
    private long    ce;
    private long    unreportedOldMarks;
    private long    sentBeforePath;

    void changePath() {
        this.trialSent = false;
        this.disabled = false;
        this.capable = false;
        // A cumulative CE increase might describe these packets from earlier paths.
        this.sentBeforePath = this.sent;
        this.unreportedOldMarks = this.sent - this.ect0 - this.ce;
    }

    boolean mayMark() {
        return !this.disabled && (this.capable || !this.trialSent);
    }

    long sentCount() {
        return this.sent;
    }

    void sentMarked() {
        this.sent++;
        this.trialSent = true;
    }

    void markedPacketLost() {
        if (!this.capable) {
            disable();
        }
    }

    void disable() {
        this.disabled = true;
    }

    void reorderedTrialAcknowledged(QuicAckFrame ack) {
        if (this.disabled || this.capable) {
            return;
        }
        // Only one marked trial can be outstanding. A cumulative report beyond
        // the previous paths' entire send count proves a mark on this path.
        boolean valid = ack.getCeCount() >= 0 && ack.getEct1Count() == 0 && ack.getEct0Count() <= this.sent && ack.getCeCount() <= this.sent - ack.getEct0Count();
        this.capable = this.ect0 + this.ce > this.sentBeforePath || valid && ack.getEct0Count() + ack.getCeCount() > this.sentBeforePath;
        // An inconclusive reordered ACK may start another trial without failing the path.
        this.trialSent = this.capable;
    }

    boolean acknowledged(QuicAckFrame ack, int newlyMarked, int newlyMarkedOnCurrentPath, boolean activeAcknowledged) {
        if (ack.getCeCount() < 0) {
            if (newlyMarkedOnCurrentPath > 0) {
                disable();
            }
            return false;
        }
        if (ack.getEct1Count() != 0 || ack.getEct0Count() < this.ect0 || ack.getCeCount() < this.ce || ack.getEct0Count() > this.sent || ack.getCeCount() > this.sent - ack.getEct0Count() || ack.getEct0Count() - this.ect0 + (ack.getCeCount() - this.ce) < newlyMarked) {
            if (activeAcknowledged) {
                disable();
            }
            return false;
        }
        long ceIncrease = ack.getCeCount() - this.ce;
        boolean increasedOnCurrentPath = ceIncrease > this.unreportedOldMarks;
        this.unreportedOldMarks = Math.min(Math.max(0, this.unreportedOldMarks - ceIncrease), this.sent - ack.getEct0Count() - ack.getCeCount());
        this.ce = ack.getCeCount();
        this.ect0 = ack.getEct0Count();
        if (newlyMarkedOnCurrentPath > 0) {
            this.capable = true;
        }
        return activeAcknowledged && !this.disabled && this.capable && increasedOnCurrentPath;
    }
}
