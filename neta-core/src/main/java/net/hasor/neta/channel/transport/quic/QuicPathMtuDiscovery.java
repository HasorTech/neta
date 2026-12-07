/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Arrays;
import java.util.function.LongSupplier;

/**
 * Demand-driven validation of the maximum UDP payload on one QUIC path.
 * All methods are called while holding the owning connection's monitor.
 */
final class QuicPathMtuDiscovery {
    static final         int  READY                  = 1;
    static final         int  SEARCHING              = 0;
    static final         int  TOO_LARGE              = -1;
    static final         int  CONSERVATIVE_UDP_LIMIT = 1452;
    private static final int  BASE                   = QuicPathValidator.MIN_PATH_DATAGRAM;
    private static final int  MAX_ATTEMPTS           = 3;
    private static final long PROBE_INTERVAL_MS      = 1000;
    private static final long PROBE_TIMEOUT_MS       = 16_000;
    private static final long RETRY_SEARCH_MS        = 600_000;

    private enum Purpose {
        INCREASE,
        REVALIDATE,
        CONFIRM_BASE
    }

    private final long         limit;
    private final LongSupplier clock;
    private final LongSupplier probeTimeoutMillis;
    private final long[]       sent            = new long[MAX_ATTEMPTS];
    private       int          current         = BASE;
    private       int          target;
    private       int          attempts;
    private       boolean      outstanding;
    private       Purpose      purpose;
    private       boolean      unusable;
    private       long         firstBaseProbe  = -1;
    private       long         largestSmallAck = -1;
    private       int          baseLossRounds;
    private       long         sentAt;
    private       long         attemptTimeout;
    private       long         nextAt;
    private       int          failedFrom;
    private       long         failedAt;

    QuicPathMtuDiscovery(long peerLimit, LongSupplier clockMillis, LongSupplier probeTimeoutMillis) {
        if (peerLimit < BASE || clockMillis == null || probeTimeoutMillis == null) {
            throw new IllegalArgumentException("Invalid path MTU discovery parameters");
        }
        this.limit = Math.min(peerLimit, 65527L);
        this.clock = clockMillis;
        this.probeTimeoutMillis = probeTimeoutMillis;
        Arrays.fill(this.sent, -1);
    }

    int currentSize() {
        return this.current;
    }

    boolean isUnusable() {
        return this.unusable;
    }

    /** A selected path starts from the base size; old probe ACKs cannot validate it. */
    void reset() {
        this.current = BASE;
        this.failedFrom = 0;
        this.unusable = false;
        startSearch(0, Purpose.INCREASE, 0);
    }

    /** Returns READY, SEARCHING, or TOO_LARGE for a complete UDP datagram size. */
    int request(int requiredSize) {
        if (requiredSize < 0 || requiredSize > this.limit) {
            return TOO_LARGE;
        }
        if (requiredSize <= BASE) {
            return READY;
        }
        long now = this.clock.getAsLong();
        expire(now);
        if (this.purpose == Purpose.REVALIDATE) {
            return SEARCHING;
        }
        if (requiredSize <= this.current) {
            return READY;
        }
        if (this.failedFrom != 0 && now - this.failedAt >= RETRY_SEARCH_MS) {
            this.failedFrom = 0;
        }
        if (this.failedFrom != 0 && requiredSize >= this.failedFrom) {
            return TOO_LARGE;
        }
        if (this.purpose == Purpose.CONFIRM_BASE) {
            return SEARCHING;
        }
        if (this.target == 0 || this.attempts >= MAX_ATTEMPTS && !this.outstanding) {
            startSearch(requiredSize, Purpose.INCREASE, now);
        }
        return SEARCHING;
    }

    /** A large data packet's loss triggers bounded revalidation of the current maximum. */
    void largeDatagramLost(int size) {
        if (this.purpose != Purpose.REVALIDATE && size > BASE && size <= this.current) {
            startSearch(this.current, Purpose.REVALIDATE, this.clock.getAsLong());
        }
    }

    void pathPacketsAcked(long largestSmall, long largestBase) {
        if (this.firstBaseProbe >= 0 && largestBase >= this.firstBaseProbe) {
            startSearch(0, Purpose.INCREASE, 0);
        } else {
            this.largestSmallAck = Math.max(this.largestSmallAck, largestSmall);
        }
    }

    private void startSearch(int target, Purpose purpose, long now) {
        this.target = target;
        this.purpose = purpose;
        this.attempts = 0;
        this.outstanding = false;
        this.nextAt = now;
        this.firstBaseProbe = -1;
        this.largestSmallAck = -1;
        this.baseLossRounds = 0;
        Arrays.fill(this.sent, -1);
    }

    /** Returns a due probe size, or zero when no probe can currently be sent. */
    int nextProbeSize() {
        long now = this.clock.getAsLong();
        expire(now);
        if (this.target == 0 || this.outstanding || this.attempts >= MAX_ATTEMPTS || now - this.nextAt < 0) {
            return 0;
        }
        return this.target;
    }

    void probeDeferred() {
        this.nextAt = Math.max(this.nextAt, this.clock.getAsLong() + 20);
    }

    /** Records a successfully sent probe; failed or blocked UDP writes must not call this. */
    void probeSent(long packetNumber, int size) {
        if (packetNumber < 0 || size != this.target || this.outstanding || this.attempts >= MAX_ATTEMPTS || this.clock.getAsLong() - this.nextAt < 0) {
            throw new IllegalStateException("No matching path MTU probe is ready");
        }
        this.sent[this.attempts++] = packetNumber;
        if (this.purpose == Purpose.CONFIRM_BASE && this.firstBaseProbe < 0) {
            this.firstBaseProbe = packetNumber;
        }
        this.outstanding = true;
        this.sentAt = this.clock.getAsLong();
        this.attemptTimeout = Math.max(PROBE_TIMEOUT_MS, this.probeTimeoutMillis.getAsLong());
    }

    /** An unsuccessful local send gives no proof of delivery and creates no in-flight packet. */
    void probeSendFailed(int size) {
        if (size != this.target || this.outstanding || this.attempts >= MAX_ATTEMPTS || this.clock.getAsLong() - this.nextAt < 0) {
            throw new IllegalStateException("No matching path MTU probe is ready");
        }
        this.sent[this.attempts++] = -1;
        this.sentAt = this.clock.getAsLong();
        failAttempt(this.sentAt);
    }

    /** A late ACK for any probe in this search remains evidence of the target size. */
    void probeAcked(long packetNumber) {
        if (packetNumber < 0) {
            return;
        }
        for (int i = 0; i < this.attempts; i++) {
            if (this.sent[i] == packetNumber) {
                this.current = Math.max(this.current, this.target);
                if (this.failedFrom != 0 && this.current >= this.failedFrom) {
                    this.failedFrom = 0;
                }
                startSearch(0, Purpose.INCREASE, 0);
                return;
            }
        }
    }

    /** Loss of an older attempt must not cancel a newer outstanding probe. */
    void probeLost(long packetNumber) {
        if (this.outstanding && this.attempts > 0 && this.sent[this.attempts - 1] == packetNumber) {
            if (this.purpose == Purpose.CONFIRM_BASE && this.largestSmallAck > packetNumber) {
                // Count only a loss that regular QUIC recovery corroborated with delivery
                // of a smaller packet sent later in this round.
                this.baseLossRounds++;
            }
            failAttempt(this.clock.getAsLong());
        }
    }

    /** Delay to the next timer action, or Long.MAX_VALUE if no search is active. */
    long nextDelayMillis() {
        long now = this.clock.getAsLong();
        expire(now);
        if (this.target == 0 || this.attempts >= MAX_ATTEMPTS && !this.outstanding) {
            return Long.MAX_VALUE;
        }
        long deadline = this.outstanding ? this.sentAt + this.attemptTimeout : this.nextAt;
        return Math.max(0, deadline - now);
    }

    private void expire(long now) {
        if (this.outstanding && now - this.sentAt >= this.attemptTimeout) {
            failAttempt(now);
        }
    }

    private void failAttempt(long now) {
        this.outstanding = false;
        this.nextAt = Math.max(now, this.sentAt + Math.max(PROBE_INTERVAL_MS, this.probeTimeoutMillis.getAsLong()));
        if (this.attempts >= MAX_ATTEMPTS) {
            if (this.purpose == Purpose.CONFIRM_BASE) {
                // An otherwise silent path may be unreachable or congested. In that case
                // let regular QUIC recovery and the idle timer handle the lack of progress.
                this.unusable = this.baseLossRounds == MAX_ATTEMPTS;
                startSearch(0, Purpose.INCREASE, 0);
                return;
            }
            if (this.failedFrom == 0 || this.target < this.failedFrom) {
                this.failedFrom = this.target;
            }
            this.failedAt = now;
            if (this.purpose == Purpose.REVALIDATE) {
                this.current = BASE;
                startSearch(BASE, Purpose.CONFIRM_BASE, this.nextAt);
            }
        }
    }
}
