/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicAckFrames;

/**
 * Tracks received packet numbers and generates ACK frames according to RFC 9000 Sections 13.2 and 19.3.
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicAckTracker {
    // At most 63 additional gap/range pairs; even eight-byte varints fit in a base-size packet.
    private static final long                PACKET_NUMBER_LIMIT     = 1L << 62;
    private static final int                 MAX_RANGES              = 64;
    // Confirmation is optional. Forgetting an old carrier only postpones pruning until a newer ACK is confirmed.
    private static final int                 MAX_ACK_CARRIERS        = 64;
    private final        TreeMap<Long, Long> ackCarriers             = new TreeMap<>();
    private final        PacketRanges        admitted;
    private final        PacketRanges        processed;
    /** Threshold of accumulated ack-eliciting packets before generating an ACK; RFC recommends 2. */
    private static final int                 ACK_ELICITING_THRESHOLD = 2;
    /** Largest packet number received so far; -1 means nothing has been received yet. */
    private              long                largestReceivedPn       = -1;
    /** Monotonic timestamp in nanoseconds when the largest packet number was received. */
    private              long                largestReceivedTime     = 0;
    /** Number of ack-eliciting packets received since the last ACK was sent. */
    private              int                 pendingAckEliciting     = 0;
    private              long                largestAckElicitingPn   = -1;
    /** Whether an ack-eliciting packet requires an immediate ACK due to reordering. */
    private              boolean             hasGap                  = false;
    /** Default exponent for the encoded ack_delay field. */
    private static final int                 ACK_DELAY_EXPONENT      = 3;
    /** Local maximum delay before sending a pending ACK. */
    private static final long                MAX_ACK_DELAY_NANOS     = TimeUnit.MILLISECONDS.toNanos(25);
    private              boolean             hasSentAck;
    private              long                firstPendingAckTime;

    QuicAckTracker() {
        this(MAX_RANGES);
    }

    QuicAckTracker(int historyLimit) {
        if (historyLimit < 1) {
            throw new IllegalArgumentException("historyLimit must be positive");
        }
        this.admitted = new PacketRanges(historyLimit);
        this.processed = new PacketRanges(historyLimit);
    }

    // Admission precedes frame effects. Only successfully processed packets can appear in an ACK.
    synchronized boolean admit(long pn) {
        return pn >= this.processed.minimum && this.admitted.add(pn);
    }

    synchronized void retire() {
        this.admitted.discardBefore(PACKET_NUMBER_LIMIT);
        this.processed.discardBefore(PACKET_NUMBER_LIMIT);
        this.ackCarriers.clear();
        this.pendingAckEliciting = 0;
        this.hasGap = false;
    }

    synchronized void ackSent(long packetNumber, byte[] ackFrame) {
        if (this.processed.minimum == PACKET_NUMBER_LIMIT) {
            return;
        }
        this.ackCarriers.put(packetNumber, QuicVarInt.decode(ackFrame, 1)[0]);
        if (this.ackCarriers.size() > MAX_ACK_CARRIERS) {
            this.ackCarriers.pollFirstEntry();
        }
    }

    synchronized boolean confirmAcks(List<long[]> ranges) {
        if (this.ackCarriers.isEmpty()) {
            return false;
        }
        long confirmedCarrier = -1;
        long confirmedReceiveNumber = -1;
        for (long[] range : ranges) {
            Map.Entry<Long, Long> carrier = this.ackCarriers.floorEntry(range[1]);
            if (carrier != null && carrier.getKey() >= range[0]) {
                confirmedCarrier = Math.max(confirmedCarrier, carrier.getKey());
                confirmedReceiveNumber = Math.max(confirmedReceiveNumber, carrier.getValue());
            }
        }
        if (confirmedCarrier < 0) {
            return false;
        }
        this.ackCarriers.headMap(confirmedCarrier, true).clear();
        // Keep the largest processed PN available for future ACKs and packet number reconstruction.
        long minimum = Math.min(confirmedReceiveNumber + 1, this.largestReceivedPn);
        this.admitted.discardBefore(minimum);
        return this.processed.discardBefore(minimum);
    }

    /** Records a received packet number and updates out-of-order state and ack-eliciting counters. */
    void onPacketReceived(long pn, boolean ackEliciting) {
        onPacketReceived(pn, ackEliciting, System.nanoTime());
    }

    synchronized void onPacketReceived(long pn, boolean ackEliciting, long receivedAt) {
        if (!this.processed.add(pn)) {
            return;
        }
        if (pn > this.largestReceivedPn) {
            this.largestReceivedPn = pn;
            this.largestReceivedTime = receivedAt;
        }

        if (ackEliciting) {
            if (this.largestAckElicitingPn >= 0 && (pn < this.largestAckElicitingPn || this.processed.ranges.floorKey(pn) > this.largestAckElicitingPn + 1)) {
                this.hasGap = true;
            }
            this.largestAckElicitingPn = Math.max(pn, this.largestAckElicitingPn);
            if (this.pendingAckEliciting == 0) {
                this.firstPendingAckTime = receivedAt;
            }
            this.pendingAckEliciting++;
        }
    }

    /** Returns whether an ACK should be sent immediately. */
    synchronized boolean shouldSendAck() {
        if (this.pendingAckEliciting <= 0) {
            return false;
        }
        // Acknowledge immediately when reordering is observed.
        if (this.hasGap) {
            return true;
        }
        // Threshold reached.
        if (this.pendingAckEliciting >= ACK_ELICITING_THRESHOLD) {
            return true;
        }
        // Maximum ACK delay exceeded.
        if (System.nanoTime() - this.firstPendingAckTime >= MAX_ACK_DELAY_NANOS) {
            return true;
        }

        // First ACK transmission.
        return !this.hasSentAck;
    }

    synchronized long remainingAckDelayNanos() {
        return this.pendingAckEliciting == 0 ? Long.MAX_VALUE : Math.max(0, MAX_ACK_DELAY_NANOS - (System.nanoTime() - this.firstPendingAckTime));
    }

    synchronized boolean hasPendingAck() {
        return this.pendingAckEliciting > 0;
    }

    /**
     * Generates an ACK frame for all packet numbers received so far.
     * @return returns null if there is currently nothing to acknowledge
     */
    synchronized byte[] generateAckFrame() {
        return generateAckFrame(true);
    }

    synchronized byte[] generateAckFrame(boolean includeDelay) {
        byte[] frame = encodeAckFrame(includeDelay);
        if (frame != null) {
            commitGeneratedAck();
        }
        return frame;
    }

    synchronized byte[] encodeAckFrame(boolean includeDelay) {
        if (this.processed.ranges.isEmpty()) {
            return null;
        }
        long delay = includeDelay ? TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - this.largestReceivedTime) >> ACK_DELAY_EXPONENT : 0;
        return QuicAckFrames.encode(this.processed.ranges, delay);
    }

    synchronized void commitGeneratedAck() {
        this.pendingAckEliciting = 0;
        this.hasGap = false;
        this.hasSentAck = true;
    }

    private static final class PacketRanges {
        private final int                 limit;
        private final TreeMap<Long, Long> ranges = new TreeMap<>();
        private       long                minimum;

        PacketRanges(int limit) {
            this.limit = limit;
        }

        boolean add(long pn) {
            if (pn < this.minimum) {
                return false;
            }
            Map.Entry<Long, Long> lower = this.ranges.floorEntry(pn);
            if (lower != null && pn <= lower.getValue()) {
                return false;
            }
            long low = lower != null && lower.getValue() == pn - 1 ? lower.getKey() : pn;
            Long upperEnd = this.ranges.remove(pn + 1);
            this.ranges.put(low, upperEnd != null ? upperEnd : pn);
            if (this.ranges.size() > this.limit) {
                this.minimum = this.ranges.pollFirstEntry().getValue() + 1;
            }
            return pn >= this.minimum;
        }

        boolean discardBefore(long floor) {
            if (floor <= this.minimum) {
                return false;
            }
            Map.Entry<Long, Long> crossing = this.ranges.lowerEntry(floor);
            this.ranges.headMap(floor, false).clear();
            if (crossing != null && crossing.getValue() >= floor) {
                this.ranges.put(floor, crossing.getValue());
            }
            this.minimum = floor;
            return true;
        }

    }

    /** Returns the largest packet number received so far. */
    synchronized long getLargestReceivedPn() {
        return this.largestReceivedPn;
    }

    /** Returns the number of ack-eliciting packets currently pending acknowledgment. */
    synchronized int getPendingAckEliciting() {
        return this.pendingAckEliciting;
    }
}
