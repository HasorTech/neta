/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.lang.ref.WeakReference;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import net.hasor.cobble.CollectionUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;
import net.hasor.neta.channel.transport.quic.recovery.QuicPacer;
import net.hasor.neta.channel.transport.quic.recovery.QuicRttEstimator;

/**
 * Tracks sent packets and implements loss detection according to RFC 9002 Section 6.
 * <p>Both packet-threshold and time-threshold loss detection are used.
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicSentPacketTracker {
    static final         int                   INITIAL                = 0;
    static final         int                   HANDSHAKE              = 1;
    static final         int                   APPLICATION            = 2;
    private static final int                   RECENT_LOSS_LIMIT      = 1024;
    private static final int                   PURE_ACK_HISTORY_LIMIT = 1024;
    private final        LongSupplier          clock;
    private final        PacketSpace[]         spaces                 = { new PacketSpace(), new PacketSpace(), new PacketSpace() };
    private final        QuicCongestionControl congestionControl      = new QuicCongestionControl();
    private final        QuicRttEstimator      rtt                    = new QuicRttEstimator();
    private final        QuicPacer             activePacer            = new QuicPacer();
    private              long                  lastSendOrder          = -1;

    QuicCongestionControl getCongestionControl() {
        return this.congestionControl;
    }

    QuicSentPacketTracker(boolean clientMode) {
        this(clientMode, () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime()));
    }

    QuicSentPacketTracker(LongSupplier clock) {
        this(false, clock);
    }

    QuicSentPacketTracker(boolean clientMode, LongSupplier clock) {
        this.clock = clock;
        this.peerCompletedAddressValidation = !clientMode;
    }

    /** RFC 9002 §6.1.1: packet reordering threshold allowed before declaring loss. */
    static final         int     PACKET_THRESHOLD     = 3;
    private static final Logger  logger               = Logger.getLogger(QuicSentPacketTracker.class);
    /** Bytes currently in flight, that is, sent but neither acknowledged nor declared lost. */
    /** Number of PTO probes sent while ACKs have not been received consecutively. */
    private              int     ptoCount             = 0;
    private              long    applicationAckDelay;
    private              boolean handshakeConfirmed;
    private              boolean peerCompletedAddressValidation;
    private              long    pathGeneration;
    private              long    activeBytesInFlight;
    // Packets outstanding when the active path filled its window can earn growth on a later ACK.
    private              long    windowLimitedThrough = -1;

    // ACKs in any packet number space split possible loss intervals on the current path.
    private final NavigableSet<Long>       acknowledgedOrders     = new TreeSet<>();
    private final NavigableMap<Long, Long> lostSendTimes          = new TreeMap<>();
    private       long                     congestionHistoryFloor = -1;

    private void forgetCongestionThrough(long order) {
        if (order > this.congestionHistoryFloor) {
            this.congestionHistoryFloor = order;
            this.acknowledgedOrders.headSet(order, true).clear();
            this.lostSendTimes.headMap(order, true).clear();
        }
    }

    private void acknowledgeCongestionOrder(long order) {
        if (order > this.congestionHistoryFloor) {
            this.lostSendTimes.remove(order);
            if (order == this.congestionHistoryFloor + 1) {
                this.congestionHistoryFloor = order;
                while (this.acknowledgedOrders.remove(this.congestionHistoryFloor + 1)) {
                    this.congestionHistoryFloor++;
                }
                return;
            }
            this.acknowledgedOrders.add(order);
            if (this.acknowledgedOrders.size() > RECENT_LOSS_LIMIT) {
                forgetCongestionThrough(this.acknowledgedOrders.first());
            }
        }
    }

    private boolean establishesPersistentCongestion(SentPacketInfo packet) {
        long order = packet.sendOrder;
        this.lostSendTimes.put(order, packet.sentTime);
        Long before = this.acknowledgedOrders.lower(order);
        Long after = this.acknowledgedOrders.higher(order);
        long first = before == null ? this.lostSendTimes.firstEntry().getValue() : this.lostSendTimes.higherEntry(before).getValue();
        long last = after == null ? this.lostSendTimes.lastEntry().getValue() : this.lostSendTimes.lowerEntry(after).getValue();
        return last - first > 3 * (baseHandshakePtoMillis() + this.applicationAckDelay);
    }

    final QuicEcnPath applicationEcn = new QuicEcnPath();

    synchronized void selectPath(boolean retainEstimates) {
        this.applicationEcn.changePath();
        forgetCongestionThrough(this.lastSendOrder);
        this.pathGeneration++;
        this.windowLimitedThrough = -1;
        this.activeBytesInFlight = 0;
        this.ptoCount = 0;
        for (PacketSpace space : this.spaces) {
            space.largestActiveAcked = -1;
        }
        if (retainEstimates) {
            setPtoTimer();
        } else {
            this.activePacer.reset();
            resetPathEstimates();
        }
    }

    synchronized void resetPathEstimates() {
        this.windowLimitedThrough = -1;
        forgetCongestionThrough(this.lastSendOrder);
        this.rtt.reset();
        this.congestionControl.reset();
        setPtoTimer();
    }

    synchronized long sendAllowance(ProbeFlight probeFlight) {
        if (probeFlight != null) {
            return QuicCongestionControl.INITIAL_WINDOW - probeFlight.bytesInFlight;
        }
        return this.congestionControl.getCwnd() - this.activeBytesInFlight;
    }

    synchronized boolean fitsSendWindow(int packetSize, ProbeFlight probeFlight) {
        if (packetSize <= sendAllowance(probeFlight)) {
            return true;
        }
        if (probeFlight == null) {
            this.windowLimitedThrough = this.lastSendOrder;
        }
        return false;
    }

    synchronized long pacingDelayNanos(int bytes, ProbeFlight probeFlight) {
        return probeFlight != null ? probeFlight.pacer.delay(bytes, System.nanoTime(), QuicCongestionControl.INITIAL_WINDOW, QuicRttEstimator.INITIAL_RTT, QuicCongestionControl.INITIAL_WINDOW) : this.activePacer.delay(bytes, System.nanoTime(), this.congestionControl.getCwnd(), this.rtt.getSmoothedRtt(), this.congestionControl.getInitialWindow());
    }

    synchronized void pacingLimitedWithDemand(long offeredBytes) {
        // Application data beyond the rate gate can still make the sender window-limited.
        if (offeredBytes >= sendAllowance(null)) {
            this.windowLimitedThrough = this.lastSendOrder;
        }
    }

    private void pacePacketSent(int bytes, ProbeFlight probeFlight) {
        if (probeFlight == null) {
            this.activePacer.sent(bytes, System.nanoTime(), this.congestionControl.getCwnd(), this.rtt.getSmoothedRtt(), this.congestionControl.getInitialWindow());
        } else {
            probeFlight.pacer.sent(bytes, System.nanoTime(), QuicCongestionControl.INITIAL_WINDOW, QuicRttEstimator.INITIAL_RTT, QuicCongestionControl.INITIAL_WINDOW);
        }
    }

    synchronized boolean peerCompletedAddressValidation() {
        return this.peerCompletedAddressValidation;
    }

    synchronized void confirmHandshake() {
        this.handshakeConfirmed = true;
        this.peerCompletedAddressValidation = true;
        setPtoTimer();
    }

    synchronized void setApplicationAckDelay(long delayMillis) {
        this.applicationAckDelay = delayMillis;
        setPtoTimer();
    }

    /**
     * Returns whether the given packet number falls inside any acknowledged range.
     */
    static boolean isAcked(long pn, List<long[]> ackedRanges, boolean descending) {
        if (descending) {
            int low = 0;
            int high = ackedRanges.size() - 1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                long[] range = ackedRanges.get(mid);
                if (pn < range[0]) {
                    low = mid + 1;
                } else if (pn > range[1]) {
                    high = mid - 1;
                } else {
                    return true;
                }
            }
            return false;
        }
        // Internal callers may supply ranges in a different order from a wire ACK.
        for (long[] range : ackedRanges) {
            if (pn >= range[0] && pn <= range[1]) {
                return true;
            }
        }
        return false;
    }

    synchronized int encodedPacketNumberLength(int level, long pn) {
        if (pn < 0 || pn >= (1L << 62)) {
            throw new IllegalStateException("QUIC packet number space exhausted");
        }
        long largestAcked = this.spaces[level].largestAckedPn;
        // Before the first ACK the whole number must fit. After it the encoding
        // window must be strictly larger than twice the distance from the ACK.
        long required = largestAcked < 0 ? pn : 2 * (pn - largestAcked);
        if (required < 0 || required > 0xffffffffL) {
            throw new IllegalStateException("QUIC packet number cannot be represented in four bytes");
        }
        return QuicPacket.packetNumberLength(required);
    }

    /**
     * Records a sent packet for later loss detection and congestion control.
     */
    synchronized void onPacketSent(long packetNumber, byte[] payload, int size, boolean ackEliciting) {
        onPacketSent(APPLICATION, packetNumber, payload, size, ackEliciting, ackEliciting);
    }

    synchronized void onPacketSent(int level, long packetNumber, byte[] payload, int size, boolean ackEliciting, boolean inFlight) {
        onPacketSent(level, packetNumber, payload, size, ackEliciting, inFlight, null);
    }

    synchronized void onPacketSent(int level, long packetNumber, byte[] payload, int size, boolean ackEliciting, boolean inFlight, ProbeFlight probeFlight) {
        recordPacketSent(level, packetNumber, payload, size, ackEliciting, inFlight, probeFlight, false, false);
    }

    synchronized void onApplicationPacketSent(long pn, byte[] payload, int size, boolean ackEliciting, boolean inFlight, ProbeFlight probeFlight, boolean ect0) {
        recordPacketSent(APPLICATION, pn, payload, size, ackEliciting, inFlight, probeFlight, false, ect0);
    }

    /** Records an ack-eliciting, in-flight PMTU probe without retransmittable contents. */
    synchronized long onPmtuProbeSent(long packetNumber, int size) {
        if (size <= 0) {
            throw new IllegalArgumentException("PMTU probe size must be positive");
        }
        recordPacketSent(APPLICATION, packetNumber, null, size, true, true, null, true, false);
        return this.pathGeneration;
    }

    private void recordPacketSent(int level, long packetNumber, byte[] payload, int size, boolean ackEliciting, boolean inFlight, ProbeFlight probeFlight, boolean pmtuProbe, boolean ect0) {
        PacketSpace space = this.spaces[level];
        SentPacketInfo info = new SentPacketInfo();
        info.packetNumber = packetNumber;
        info.pathGeneration = probeFlight == null ? this.pathGeneration : -1;
        info.probeFlight = probeFlight;
        info.sendOrder = ++this.lastSendOrder;
        info.payload = payload;
        info.size = size;
        info.sentTime = this.clock.getAsLong();
        info.ackEliciting = ackEliciting;
        info.inFlight = inFlight;
        info.hadRttSample = this.rtt.hasSample();
        info.pmtuProbe = pmtuProbe;
        info.ect0 = ect0;
        if (ect0) {
            this.applicationEcn.sentMarked();
        }

        if (inFlight) {
            pacePacketSent(size, probeFlight);
        }

        if (!ackEliciting && !inFlight && payload == null && !ect0 && !pmtuProbe) {
            // ACK-only packets can be acknowledged and advance loss detection,
            // but the peer is not required to acknowledge them. Keep only a
            // bounded recent history, separate from recoverable packets.
            space.pureAckPackets.put(packetNumber, info);
            if (space.pureAckPackets.size() > PURE_ACK_HISTORY_LIMIT) {
                space.pureAckPackets.remove(space.pureAckPackets.keySet().iterator().next());
            }
        } else {
            space.sentPackets.add(info);
        }
        space.recordSentNumber(packetNumber);
        if (inFlight) {
            if (probeFlight != null) {
                probeFlight.bytesInFlight += size;
            } else {
                this.activeBytesInFlight += size;
                if (this.activeBytesInFlight >= this.congestionControl.getCwnd()) {
                    this.windowLimitedThrough = info.sendOrder;
                }
            }
        }

        if (info.elicitsPto()) {
            space.ptoElicitingInFlight++;
            space.lastPtoElicitingSent = info.sentTime;
            setPtoTimer();
        }
    }

    /**
     * Processes received ACK ranges.
     * <p>Returns newly acknowledged byte counts and payloads declared lost.
     */
    synchronized AckResult onAckReceived(int level, List<long[]> ackedRanges, long ceCount) throws QuicException {
        return onAckReceived(level, ackedRanges, ceCount, true);
    }

    synchronized AckResult onAckReceived(int level, List<long[]> ackedRanges, long ceCount, boolean arrivedOnActivePath) throws QuicException {
        return onAckReceived(level, ackedRanges, ceCount, arrivedOnActivePath, 0);
    }

    synchronized AckResult onAckReceived(int level, List<long[]> ackedRanges, long ceCount, boolean arrivedOnActivePath, long delayMicros) throws QuicException {
        QuicAckFrame feedback = new QuicAckFrame(ackedRanges, 0, 0, 0, ceCount, 0);
        return onAckReceived(level, ackedRanges, feedback, arrivedOnActivePath, delayMicros);
    }

    synchronized AckResult onAckReceived(int level, List<long[]> ackedRanges, QuicAckFrame feedback, boolean arrivedOnActivePath, long delayMicros) throws QuicException {
        return onAckReceivedAt(level, ackedRanges, feedback, arrivedOnActivePath, delayMicros, this.clock.getAsLong());
    }

    synchronized AckResult onAckReceivedAt(int level, List<long[]> ackedRanges, QuicAckFrame feedback, boolean arrivedOnActivePath, long delayMicros, long receivedAtMillis) throws QuicException {
        PacketSpace space = this.spaces[level];
        if (CollectionUtils.isEmpty(ackedRanges)) {
            return AckResult.EMPTY;
        }

        long now = this.clock.getAsLong();

        // Find the largest packet number acknowledged by this ACK.
        long newLargestAcked = -1;
        long previousLow = Long.MAX_VALUE;
        boolean descending = true;

        for (long[] range : ackedRanges) {
            if (range == null || range.length != 2 || range[0] < 0 || range[0] > range[1]) {
                throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Invalid ACK range");
            }

            descending &= range[1] < previousLow;
            previousLow = range[0];
            if (range[1] > newLargestAcked) {
                newLargestAcked = range[1];
            }
        }

        if (newLargestAcked > space.largestSentPn) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "ACK acknowledges an unsent packet");
        }

        if (!space.skippedNumbers.isEmpty()) {
            for (long[] range : ackedRanges) {
                Map.Entry<Long, Long> gap = space.skippedNumbers.floorEntry(range[1]);
                if (gap != null && gap.getValue() >= range[0]) {
                    throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "ACK covers a skipped packet number");
                }
            }
        }

        boolean advancesLargest = newLargestAcked > space.largestAckedPn;
        space.largestAckedPn = Math.max(space.largestAckedPn, newLargestAcked);

        AckResult result = null;
        SentPacketInfo largestNewlyAcked = null;
        SentPacketInfo firstAcked = null;
        SentPacketInfo lastAcked = null;
        boolean activeEliciting = false;
        int newlyMarked = 0;
        int newlyMarkedOnCurrentPath = 0;
        long largestActiveOrder = -1;
        for (Collection<SentPacketInfo> history : List.of(space.sentPackets, space.recentLosses, space.pureAckPackets.values())) {
            Iterator<SentPacketInfo> it = history.iterator();

            while (it.hasNext()) {
                SentPacketInfo info = it.next();
                if (isAcked(info.packetNumber, ackedRanges, descending)) {
                    if (result == null) {
                        result = new AckResult();
                    }
                    if (lastAcked == null) {
                        firstAcked = info;
                    } else {
                        lastAcked.nextAcked = info;
                    }
                    lastAcked = info;
                    if (info.pmtuProbe) {
                        result.pmtuEvents.add(new PmtuProbeEvent(info.packetNumber, info.size, info.pathGeneration, true, history == space.recentLosses));
                    }

                    byte[] payload = info.lostPayload == null ? info.payload : info.lostPayload.get();
                    if (payload != null) {
                        result.ackedPayloads.add(payload);
                    }
                    if (largestNewlyAcked == null || info.packetNumber > largestNewlyAcked.packetNumber) {
                        largestNewlyAcked = info;
                    }
                    if (info.ect0) {
                        newlyMarked++;
                    }

                    if (info.pathGeneration == this.pathGeneration) {
                        if (level == APPLICATION && info.ackEliciting && !info.pmtuProbe) {
                            if (info.size < QuicPathValidator.MIN_PATH_DATAGRAM) {
                                result.largestSmallAck = Math.max(result.largestSmallAck, info.packetNumber);
                            } else if (info.size == QuicPathValidator.MIN_PATH_DATAGRAM) {
                                result.largestBaseAck = Math.max(result.largestBaseAck, info.packetNumber);
                            }
                        }

                        space.largestActiveAcked = Math.max(space.largestActiveAcked, info.packetNumber);
                        acknowledgeCongestionOrder(info.sendOrder);
                        largestActiveOrder = Math.max(largestActiveOrder, info.sendOrder);
                        if (info.ect0) {
                            newlyMarkedOnCurrentPath++;
                        }
                        activeEliciting |= info.ackEliciting;
                    }

                    if (history == space.sentPackets && info.elicitsPto()) {
                        space.ptoElicitingInFlight--;
                    }

                    if (info.inFlight && !info.declaredLost) {
                        removeFlightBytes(info);
                        result.ackedBytes += info.size;
                    }
                    it.remove();
                }
            }
        }

        if (result == null) {
            return AckResult.EMPTY;
        }

        result.largestNewlyAcked = largestNewlyAcked.packetNumber;

        // Probe copies share encoded bytes. Once one is acknowledged, the other
        // packet records still count in flight, but their data must not be sent again.
        if (!result.ackedPayloads.isEmpty()) {
            for (SentPacketInfo packet : space.sentPackets) {
                if (result.ackedPayloads.contains(packet.payload)) {
                    packet.payload = null;
                }
            }

            for (SentPacketInfo packet : space.recentLosses) {
                if (packet.lostPayload != null && result.ackedPayloads.contains(packet.lostPayload.get())) {
                    packet.lostPayload.clear();
                }
            }
        }

        if (arrivedOnActivePath && activeEliciting && largestNewlyAcked.pathGeneration == this.pathGeneration && largestNewlyAcked.packetNumber == newLargestAcked) {
            recordRttSample(Math.max(1, receivedAtMillis - largestNewlyAcked.sentTime), delayMicros);
        }

        boolean activeAcknowledged = largestActiveOrder >= 0;
        if (level == APPLICATION && advancesLargest && this.applicationEcn.acknowledged(feedback, newlyMarked, newlyMarkedOnCurrentPath, activeAcknowledged)) {
            this.congestionControl.onCongestionEvent(largestActiveOrder, this.lastSendOrder);
        }

        if (level == APPLICATION && !advancesLargest && newlyMarkedOnCurrentPath > 0) {
            this.applicationEcn.reorderedTrialAcknowledged(feedback);
        }
        boolean persistent = detectLoss(space, now, result);

        // Loss is processed first. Each ACKed packet retains its own send epoch;
        // a mixed ACK must not grow the window for pre-recovery bytes.
        for (SentPacketInfo packet = firstAcked; packet != null; packet = packet.nextAcked) {
            if (packet.pathGeneration == this.pathGeneration) {
                // Any newly acknowledged packet can end recovery. Only outstanding
                // in-flight bytes can contribute to subsequent window growth.
                int growthBytes = packet.inFlight && !packet.declaredLost ? packet.size : 0;
                this.congestionControl.onPacketsAcked(growthBytes, packet.sendOrder, packet.sendOrder <= this.windowLimitedThrough);
            }
        }

        if (persistent) {
            onPersistentCongestion();
        }
        if (level == HANDSHAKE) {
            this.peerCompletedAddressValidation = true;
        }
        if (activeAcknowledged && this.peerCompletedAddressValidation) {
            this.ptoCount = 0;
        }
        setPtoTimer();

        return result;
    }

    /**
     * Returns whether the PTO timer has expired.
     */
    synchronized boolean isPtoExpired() {
        return isPtoExpired(APPLICATION);
    }

    synchronized boolean isPtoExpired(int level) {
        PacketSpace space = this.spaces[level];
        if (!space.ptoArmed) {
            return false;
        }

        return this.clock.getAsLong() - space.ptoExpiry >= 0;
    }

    synchronized int expiredHandshakeProbeLevel() {
        PacketSpace initial = this.spaces[INITIAL];
        PacketSpace handshake = this.spaces[HANDSHAKE];
        int first = initial.ptoArmed && (!handshake.ptoArmed || initial.ptoExpiry - handshake.ptoExpiry <= 0) ? INITIAL : HANDSHAKE;
        return isPtoExpired(first) ? first : -1;
    }

    synchronized boolean canSendCompanionProbe(int level) {
        return this.spaces[level].ptoArmed;
    }

    /**
     * Invoked when sending a PTO probe packet.
     * <p>This increments the PTO counter and resets the timer.
     */
    synchronized void onPtoSent() {
        this.ptoCount = Math.min(this.ptoCount + 1, 62);
        setPtoTimer();
    }

    /**
     * Returns the number of bytes currently in flight.
     */
    synchronized boolean hasInFlightApplicationPtoPackets() {
        return this.spaces[APPLICATION].ptoElicitingInFlight > 0;
    }

    synchronized long getBytesInFlight() {
        return this.activeBytesInFlight;
    }

    synchronized void recordRttSample(long millis, long ackDelayMicros) {
        this.rtt.recordSample(millis, ackDelayMicros);
    }

    /**
     * Returns the smoothed RTT.
     */
    synchronized long getSmoothedRtt() {
        return (long) this.rtt.getSmoothedRtt();
    }

    /**
     * Returns the minimum RTT observed so far.
     */
    synchronized long getMinRtt() {
        return this.rtt.getMinRtt();
    }

    /**
     * Returns the RTT variation value.
     */
    synchronized long getRttVar() {
        return this.rtt.getRttVar();
    }

    // ── Internal helpers ──────────────────────────────────────────────

    /**
     * Returns the number of sent packets that remain unacknowledged.
     */
    synchronized int getUnackedCount() {
        int count = 0;
        for (PacketSpace space : this.spaces)
            count += space.sentPackets.size();

        return count;
    }

    /** Snapshot of outstanding packet numbers and their monotonic send times in milliseconds. */
    synchronized Map<Long, Long> unackedSendTimesMillis(int level) {
        Map<Long, Long> times = new LinkedHashMap<>();
        for (SentPacketInfo packet : this.spaces[level].sentPackets) {
            times.put(packet.packetNumber, packet.sentTime);
        }
        return times;
    }

    synchronized int getPureAckHistoryCount(int level) {
        return this.spaces[level].pureAckPackets.size();
    }

    private void removeFlightBytes(SentPacketInfo packet) {
        if (packet.probeFlight != null) {
            packet.probeFlight.bytesInFlight -= packet.size;
            packet.probeFlight = null;
        } else if (packet.pathGeneration == this.pathGeneration) {
            this.activeBytesInFlight -= packet.size;
        }
    }

    synchronized void discardSpace(int level) {
        PacketSpace space = this.spaces[level];
        space.skippedNumbers.clear();
        discardRecovery(space);
        this.ptoCount = 0;
        setPtoTimer();
    }

    /** Rejection removes 0-RTT flight bytes. The application PN space continues at 1-RTT. */
    synchronized void discardRejectedEarlyPackets() {
        discardRecovery(this.spaces[APPLICATION]);
        setPtoTimer();
    }

    synchronized void resetRecoveryForRetry() {
        // Retry restarts recovery while packet numbers and their gaps continue.
        for (PacketSpace space : this.spaces) {
            discardRecovery(space);
            space.largestActiveAcked = -1;
            space.largestAckedPn = -1;
        }
        this.ptoCount = 0;
        this.activePacer.reset();
        resetPathEstimates();
    }

    private void discardRecovery(PacketSpace space) {
        for (SentPacketInfo packet : space.sentPackets) {
            if (packet.inFlight) {
                removeFlightBytes(packet);
            }
        }
        space.sentPackets.clear();
        space.pureAckPackets.clear();
        for (SentPacketInfo packet : space.recentLosses) {
            this.lostSendTimes.remove(packet.sendOrder);
        }
        space.recentLosses.clear();
        space.ptoElicitingInFlight = 0;
        space.ptoArmed = false;
        space.lossArmed = false;
    }

    synchronized long getRecoveryDelay(int level) {
        PacketSpace space = this.spaces[level];
        if (space.lossArmed) {
            return Math.max(0, space.lossExpiry - this.clock.getAsLong());
        }
        if (space.ptoArmed) {
            return Math.max(0, space.ptoExpiry - this.clock.getAsLong());
        }

        return Long.MAX_VALUE;
    }

    synchronized AckResult onLossTimeout(int level) {
        PacketSpace space = this.spaces[level];
        long now = this.clock.getAsLong();
        if (!space.lossArmed || now - space.lossExpiry < 0) {
            return AckResult.EMPTY;
        }

        AckResult result = new AckResult();

        if (detectLoss(space, now, result)) {
            onPersistentCongestion();
        }
        setPtoTimer();
        return result;
    }

    synchronized byte[] getProbePayload(int level) {
        PacketSpace space = this.spaces[level];
        for (SentPacketInfo packet : space.sentPackets) {
            if (packet.elicitsPto() && packet.payload != null) {
                return packet.payload;
            }
        }

        return null;
    }

    /**
     * Detects loss using both packet-threshold and time-threshold rules.
     */
    private boolean detectLoss(PacketSpace space, long now, AckResult result) {
        boolean persistent = false;
        long retiredThrough = this.congestionHistoryFloor;
        space.lossArmed = false;
        long lossDelay = this.rtt.lossDelayMillis();

        Iterator<SentPacketInfo> it = space.sentPackets.iterator();
        while (it.hasNext()) {
            SentPacketInfo info = it.next();
            boolean active = info.pathGeneration == this.pathGeneration;
            long largest = active ? space.largestActiveAcked : space.largestAckedPn;
            if (info.packetNumber > largest) {
                continue; // No newer ACK is available yet, so loss cannot be declared.
            }

            boolean packetThresholdLost = (largest - info.packetNumber) >= PACKET_THRESHOLD;
            boolean timeThresholdLost = (now - info.sentTime) >= lossDelay;

            if (packetThresholdLost || timeThresholdLost) {
                logger.info("Packet " + info.packetNumber + " declared lost (pktThreshold=" + packetThresholdLost + ", timeThreshold=" + timeThresholdLost + ")");
                if (info.pmtuProbe) {
                    result.pmtuEvents.add(new PmtuProbeEvent(info.packetNumber, info.size, info.pathGeneration, false, false));
                } else if (active && space == this.spaces[APPLICATION] && info.ackEliciting && info.size > QuicPathValidator.MIN_PATH_DATAGRAM) {
                    result.largestLostDatagram = Math.max(result.largestLostDatagram, info.size);
                }
                if (info.payload != null) {
                    result.lostPayloads.add(info.payload);
                    info.lostPayload = new WeakReference<>(info.payload);
                    info.payload = null;
                }
                if (info.elicitsPto()) {
                    space.ptoElicitingInFlight--;
                }
                if (info.inFlight) {
                    removeFlightBytes(info);
                    if (active && (!info.pmtuProbe || info.size <= QuicPathValidator.MIN_PATH_DATAGRAM)) {
                        this.congestionControl.onCongestionEvent(info.sendOrder, this.lastSendOrder);
                        if (info.hadRttSample && info.ackEliciting && info.sendOrder > this.congestionHistoryFloor) {
                            persistent |= establishesPersistentCongestion(info);
                        }
                    }
                }
                if (active && info.ect0) {
                    this.applicationEcn.markedPacketLost();
                }
                info.declaredLost = true;
                it.remove();
                if (space.recentLosses.size() == RECENT_LOSS_LIMIT) {
                    SentPacketInfo retired = space.recentLosses.removeFirst();
                    if (retired.pathGeneration == this.pathGeneration) {
                        retiredThrough = Math.max(retiredThrough, retired.sendOrder);
                        // A single loss batch can exceed the history limit. Until
                        // it finishes, keep both extrema between adjacent ACKs.
                        Long earlier = this.lostSendTimes.lowerKey(retired.sendOrder);
                        Long later = this.lostSendTimes.higherKey(retired.sendOrder);
                        if (earlier != null && later != null && this.acknowledgedOrders.subSet(earlier, later).isEmpty()) {
                            this.lostSendTimes.remove(retired.sendOrder);
                        }
                    }
                }
                space.recentLosses.addLast(info);
            } else {
                long deadline = info.sentTime + lossDelay;
                if (!space.lossArmed || deadline - space.lossExpiry < 0) {
                    space.lossArmed = true;
                    space.lossExpiry = deadline;
                }
            }
        }
        forgetCongestionThrough(retiredThrough);
        return persistent;
    }

    private void onPersistentCongestion() {
        this.congestionControl.onPersistentCongestion();
        this.rtt.resetMinimumToLatestSample();
        forgetCongestionThrough(this.lastSendOrder);
    }

    /**
     * Sets the PTO timer based on the current RTT estimate.
     */
    private void setPtoTimer() {
        boolean lossTimerArmed = hasArmedLossTimer();
        for (int level = 0; level < this.spaces.length; level++) {
            PacketSpace space = this.spaces[level];
            space.ptoArmed = !lossTimerArmed && space.probeAllowed && space.ptoElicitingInFlight != 0 && (level != APPLICATION || this.handshakeConfirmed);
            space.ptoExpiry = space.ptoArmed ? space.lastPtoElicitingSent + probeTimeout(level) : 0;
        }
    }

    synchronized boolean hasArmedLossTimer() {
        for (PacketSpace space : this.spaces) {
            if (space.lossArmed) {
                return true;
            }
        }
        return false;
    }

    synchronized void allowHandshakeProbes(boolean initial, boolean handshake) {
        if (this.spaces[INITIAL].probeAllowed != initial || this.spaces[HANDSHAKE].probeAllowed != handshake) {
            this.spaces[INITIAL].probeAllowed = initial;
            this.spaces[HANDSHAKE].probeAllowed = handshake;
            setPtoTimer();
        }
    }

    private long probeTimeout(int level) {
        double pto = baseHandshakePtoMillis();
        if (level == APPLICATION) {
            pto += this.applicationAckDelay;
        }
        long timeout = (long) Math.ceil(Math.scalb(pto, this.ptoCount));
        return Math.min(timeout, Long.MAX_VALUE / 4);
    }

    synchronized long getBaseHandshakeProbeTimeout() {
        return (long) Math.ceil(baseHandshakePtoMillis());
    }

    private double baseHandshakePtoMillis() {
        return this.rtt.probeTimeoutMillis();
    }

    synchronized long getHandshakeProbeTimeout() {
        return probeTimeout(HANDSHAKE);
    }

    synchronized long getApplicationProbeTimeout() {
        return getBaseHandshakeProbeTimeout() + this.applicationAckDelay;
    }

    synchronized long getBackedOffApplicationProbeTimeout() {
        return probeTimeout(APPLICATION);
    }

    synchronized long getPathValidationProbeTimeout() {
        long initialPto = 3 * QuicRttEstimator.INITIAL_RTT + this.applicationAckDelay;
        return Math.max(initialPto, probeTimeout(APPLICATION));
    }

    /** Congestion accounting for validation traffic sent to one alternate address. */
    static final class ProbeFlight {
        private final QuicPacer pacer = new QuicPacer();
        private       long      bytesInFlight;
    }

    private static final class PacketSpace {
        final                LinkedList<SentPacketInfo>          sentPackets        = new LinkedList<>();
        final                LinkedHashMap<Long, SentPacketInfo> pureAckPackets     = new LinkedHashMap<>();
        final                ArrayDeque<SentPacketInfo>          recentLosses       = new ArrayDeque<>();
        // Store inclusive gaps independently of ACK/loss retirement. Retry keeps the Initial number space.
        final                TreeMap<Long, Long>                 skippedNumbers     = new TreeMap<>();
        private static final int                                 MAX_SKIPPED_RANGES = 64;
        long    largestActiveAcked = -1;
        long    largestAckedPn     = -1;
        long    largestSentPn      = -1;
        long    lastPtoElicitingSent;
        int     ptoElicitingInFlight;
        boolean probeAllowed       = true;
        boolean ptoArmed;
        long    ptoExpiry;
        boolean lossArmed;
        long    lossExpiry;

        void recordSentNumber(long pn) {
            if (pn == largestSentPn + 1) {
                largestSentPn = pn;
                return;
            }
            if (pn > largestSentPn) {
                skippedNumbers.put(largestSentPn + 1, pn - 1);
                largestSentPn = pn;
            } else {
                Map.Entry<Long, Long> gap = skippedNumbers.floorEntry(pn);
                if (gap == null || gap.getValue() < pn) {
                    return;
                }
                long start = gap.getKey();
                long end = gap.getValue();
                skippedNumbers.remove(start);
                if (start < pn) {
                    skippedNumbers.put(start, pn - 1);
                }
                if (pn < end) {
                    skippedNumbers.put(pn + 1, end);
                }
            }
            if (skippedNumbers.size() > MAX_SKIPPED_RANGES) {
                skippedNumbers.pollFirstEntry();
            }
        }

    }

    static final class AckResult {
        private static final AckResult            EMPTY         = new AckResult(Collections.emptyList());
        final                List<byte[]>         lostPayloads;
        final                Set<byte[]>          ackedPayloads = new HashSet<>();
        final                List<PmtuProbeEvent> pmtuEvents    = new ArrayList<>();
        int  largestLostDatagram;
        long largestSmallAck   = -1;
        long largestBaseAck    = -1;
        long ackedBytes;
        long largestNewlyAcked = -1;

        private AckResult() {
            this(new ArrayList<>());
        }

        private AckResult(List<byte[]> lostPayloads) {
            this.lostPayloads = lostPayloads;
        }
    }

    /** Immutable notification, delivered by the caller after the tracker lock has been released. */
    static final class PmtuProbeEvent {
        final long    packetNumber;
        final int     size;
        final long    pathGeneration;
        final boolean acknowledged;
        final boolean previouslyLost;

        private PmtuProbeEvent(long packetNumber, int size, long pathGeneration, boolean acknowledged, boolean previouslyLost) {
            this.packetNumber = packetNumber;
            this.size = size;
            this.pathGeneration = pathGeneration;
            this.acknowledged = acknowledged;
            this.previouslyLost = previouslyLost;
        }
    }

    /**
     * Tracking information for a sent packet.
     */
    private static class SentPacketInfo {
        long                  pathGeneration;
        ProbeFlight           probeFlight;
        long                  packetNumber;
        long                  sendOrder;
        SentPacketInfo        nextAcked;
        byte[]                payload;
        WeakReference<byte[]> lostPayload;
        int                   size;
        long                  sentTime;
        boolean               ackEliciting;
        boolean               inFlight;
        boolean               declaredLost;
        boolean               hadRttSample;
        boolean               pmtuProbe;
        boolean               ect0;

        boolean elicitsPto() {
            // Alternate path validation has its own retry timer. Packets sent on a
            // formerly active path stay eligible so reliable data can be retransmitted after migration.
            return this.ackEliciting && this.pathGeneration >= 0;
        }
    }
}
