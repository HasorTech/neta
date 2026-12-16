package net.hasor.neta.channel.transport.udt;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.concurrent.TimeUnit;

/** Tracks the sequence range and retained slices of the current queued write. */
final class UdtSendWindow {
    private static final int                             SEQUENCE_MASK    = Integer.MAX_VALUE;
    private static final long                            ACK_TIMEOUT      = TimeUnit.SECONDS.toNanos(30);
    private final        LinkedHashMap<Integer, Segment> flight           = new LinkedHashMap<>();
    private final        UdtCongestionControl            congestion;
    private final        UdtCongestionController         controller;
    private final        UdtCongestionContext            controlContext;
    private              long                            lastTimeout;
    private              boolean                         timeoutSeen;
    private              long                            lastDataSend;
    private              boolean                         sentData;
    private              boolean                         probeHeadSent;
    private              int                             sendBase;
    private              int                             nextSequence;
    private              int                             peerLimit;
    private              int                             lastCreditSerial = -1;
    private              int                             offset;
    private              boolean                         abandoning;
    private              int                             droppedFirst;
    private              int                             droppedLast;
    private              long                            dropStarted;
    private              long                            lastDrop;
    private              long                            rtt              = 100_000;
    private              long                            variance         = 50_000;

    UdtSendWindow(int initialSequence, int peerLimit, int packetSize, long now) {
        this(initialSequence, peerLimit, packetSize, now, null);
    }

    UdtSendWindow(int initialSequence, int peerLimit, int packetSize, long now, UdtCongestionController controller) {
        this.controller = controller;
        this.sendBase = initialSequence;
        this.nextSequence = initialSequence;
        this.peerLimit = peerLimit;
        this.congestion = controller != null ? null : new UdtCongestionControl(initialSequence, Math.min(peerLimit, 32_768), packetSize, now);
        this.controlContext = controller == null ? null : new UdtCongestionContext(packetSize, initialSequence);
    }

    void connected() {
        if (this.controller != null)
            this.controller.onConnect(this.controlContext);
    }

    void closed() {
        if (this.controller != null)
            this.controller.onClose(this.controlContext);
    }

    void received(int sequence, int length) {
        if (this.controller != null)
            this.controller.onPacketReceived(this.controlContext, sequence, length);
    }

    int ackDelayMillis() {
        return this.controlContext == null ? 10 : this.controlContext.getAckIntervalMillis();
    }

    int customTimeoutMillis() {
        return this.controlContext == null ? 0 : this.controlContext.getRetransmissionTimeoutMillis();
    }

    int ackPacketInterval() {
        return this.controlContext == null ? 64 : this.controlContext.getAckPacketInterval();
    }

    long rttMicros() {
        return this.rtt;
    }

    long varianceMicros() {
        return this.variance;
    }

    void acknowledge(int nextExpected, int credit, int serial, int rate, int bandwidth, long now) {
        int count = distance(this.sendBase, nextExpected);
        if (nextExpected < 0 || count > this.flight.size()) {
            return;
        }
        if (credit >= 0 && newerCredit(serial)) {
            this.peerLimit = credit;
            this.lastCreditSerial = serial;
        } else {
            rate = 0;
            bandwidth = 0;
        }
        for (int i = 0; i < count; i++) {
            Segment segment = this.flight.remove(this.sendBase);
            this.sendBase = next(this.sendBase);
            if (i == count - 1 && !segment.retransmitted) {
                long sample = TimeUnit.NANOSECONDS.toMicros(now - segment.sentAt);
                this.variance = (3 * this.variance + Math.abs(this.rtt - sample)) / 4;
                this.rtt = (7 * this.rtt + sample) / 8;
            }
        }
        if (this.congestion != null)
            this.congestion.onAck(count, rate, bandwidth, this.rtt, now);
        if (this.controller != null) {
            this.controlContext.acknowledged(this.rtt, rate, bandwidth);
            this.controller.onAcknowledge(this.controlContext, nextExpected, count);
        }
    }

    private boolean newerCredit(int serial) {
        int delta = distance(this.lastCreditSerial, serial);
        return serial >= 0 && (this.lastCreditSerial < 0 || (delta > 0 && delta < 1 << 30));
    }

    boolean acceptsAck(int sequence) {
        int distance = distance(this.sendBase, sequence);
        return sequence >= 0 && (distance <= this.flight.size() || distance > 1 << 30);
    }

    boolean onExpiration(long now) {
        if (this.flight.isEmpty())
            return false;
        if (!this.abandoning) {
            for (Segment segment : this.flight.values())
                segment.reportedLost = true;
            notifyTimeout(retransmitInterval(), now);
        }
        return true;
    }

    boolean reportLoss(ByteBuffer report) {
        if (!validLossReport(report.duplicate()))
            return false;
        int firstLost = -1;
        while (report.remaining() >= Integer.BYTES) {
            int marker = report.getInt();
            int first = marker & SEQUENCE_MASK;
            int last = marker < 0 ? report.getInt() : first;
            int span = distance(first, last);
            for (var entry : this.flight.entrySet()) {
                if (distance(first, entry.getKey()) <= span) {
                    entry.getValue().reportedLost = true;
                    if (firstLost < 0)
                        firstLost = entry.getKey();
                }
            }
        }
        if (firstLost >= 0) {
            if (this.congestion != null)
                this.congestion.onLoss(firstLost, (this.nextSequence - 1) & SEQUENCE_MASK, this.rtt);
            if (this.controller != null)
                this.controller.onLoss(this.controlContext, firstLost);
        }
        return true;
    }

    private boolean validLossReport(ByteBuffer report) {
        if (!report.hasRemaining() || report.remaining() % Integer.BYTES != 0)
            return false;
        while (report.hasRemaining()) {
            int first = report.getInt();
            if (first < 0) {
                if (!report.hasRemaining())
                    return false;
                int last = report.getInt();
                if (last < 0 || distance(first & SEQUENCE_MASK, last) >= 1 << 30)
                    return false;
            }
        }
        return true;
    }

    int delayNanos(long now) {
        long remaining = !this.sentData ? 0 : sendIntervalNanos() - (now - this.lastDataSend);
        return (int) (remaining > 0 ? Math.min(remaining, Integer.MAX_VALUE) : TimeUnit.MILLISECONDS.toNanos(2));
    }

    int send(byte[] data, int capacity, long now, PacketWriter writer) throws IOException {
        long retransmitAfter = retransmitInterval();
        for (var entry : this.flight.entrySet()) {
            Segment segment = entry.getValue();
            if (now - segment.firstSentAt >= ACK_TIMEOUT) {
                throw new SocketTimeoutException("UDT data acknowledgement timed out");
            }
            if (segment.reportedLost || now - segment.sentAt >= retransmitAfter) {
                if (!segment.reportedLost)
                    notifyTimeout(retransmitAfter, now);
                if (!sendPacket(writer, entry.getKey(), data, segment.offset, segment.length, now, false)) {
                    return 0;
                }
                if (this.controller != null)
                    this.controller.onPacketSent(this.controlContext, entry.getKey(), segment.length, true);
                segment.sentAt = now;
                segment.retransmitted = true;
                segment.reportedLost = false;
            }
        }

        while (this.offset < data.length) {
            int sendLimit = Math.min(window(), this.peerLimit);
            if (this.flight.size() >= sendLimit)
                break;
            int length = Math.min(capacity, data.length - this.offset);
            boolean probeHead = this.controller == null && (this.nextSequence & 15) == 0 && data.length - this.offset > length && this.flight.size() + 1 < sendLimit;
            if (!sendPacket(writer, this.nextSequence, data, this.offset, length, now, probeHead)) {
                return 0;
            }
            if (this.controller != null) {
                this.controlContext.sent(this.nextSequence);
                this.controller.onPacketSent(this.controlContext, this.nextSequence, length, false);
            }
            this.flight.put(this.nextSequence, new Segment(this.offset, length, now));
            this.nextSequence = next(this.nextSequence);
            this.offset += length;
        }

        if (this.offset == data.length && this.flight.isEmpty()) {
            this.offset = 0;
            return data.length;
        }
        return 0;
    }

    private int window() {
        return this.controlContext == null ? this.congestion.window() : Math.min(32_768, this.controlContext.getCongestionWindow());
    }

    private long sendIntervalNanos() {
        return this.controlContext == null ? this.congestion.intervalNanos() : this.controlContext.getSendIntervalNanos();
    }

    private void notifyTimeout(long interval, long now) {
        // Both the EXP timer and individual segments can report the same timeout round.
        if (this.timeoutSeen && now - this.lastTimeout < interval) {
            return;
        }
        this.timeoutSeen = true;
        this.lastTimeout = now;

        if (this.controller == null) {
            this.congestion.onTimeout(this.rtt);
        } else {
            this.controller.onTimeout(this.controlContext);
        }
    }

    private long retransmitInterval() {
        int custom = customTimeoutMillis();
        if (custom > 0) {
            return TimeUnit.MILLISECONDS.toNanos(custom);
        }

        // Even on a stable path, a cumulative ACK can wait until the next feedback tick.
        long micros = this.rtt + 4 * this.variance + UdtCongestionControl.SYN_MICROS;
        return TimeUnit.MICROSECONDS.toNanos(Math.min(4_000_000, Math.max(100_000, micros)));
    }

    int expireMessage(int length, int capacity, long now, DropWriter writer) throws IOException {
        if (!this.abandoning) {
            if (this.offset == 0 || (this.offset == length && this.flight.isEmpty())) {
                int result = this.offset == 0 ? -1 : length;
                this.offset = 0;
                return result;
            }

            int sentSegments = (this.offset - 1) / capacity + 1;
            this.droppedFirst = (this.nextSequence - sentSegments) & SEQUENCE_MASK;
            if (this.offset < length) {
                // Reserve a sequence that the receiver can acknowledge even if it ACKed the prefix.
                var marker = new Segment(this.offset, 0, now);
                marker.retransmitted = true;
                this.flight.put(this.nextSequence, marker);
                this.nextSequence = next(this.nextSequence);
            }
            this.droppedLast = (this.nextSequence - 1) & SEQUENCE_MASK;
            this.abandoning = true;
            this.dropStarted = now;
            this.lastDrop = now;
            writer.send(this.droppedFirst, this.droppedLast);
            return 0;
        }
        if (this.flight.isEmpty()) {
            this.abandoning = false;
            this.offset = 0;
            return -1;
        }
        if (now - this.dropStarted >= ACK_TIMEOUT) {
            throw new SocketTimeoutException("UDT message abandonment was not acknowledged");
        }
        if (now - this.lastDrop >= TimeUnit.MICROSECONDS.toNanos(Math.max(20_000, this.rtt))) {
            this.lastDrop = now;
            writer.send(this.droppedFirst, this.droppedLast);
        }
        return 0;
    }

    private boolean sendPacket(PacketWriter writer, int sequence, byte[] data, int offset, int length, long now, boolean probeHead) throws IOException {
        if (this.sentData && !this.probeHeadSent && now - this.lastDataSend < sendIntervalNanos()) {
            return false;
        }
        if (!writer.send(sequence, data, offset, length)) {
            return false;
        }
        this.sentData = true;
        this.probeHeadSent = probeHead;
        this.lastDataSend = now;
        return true;
    }

    private static int next(int sequence) {
        return (sequence + 1) & SEQUENCE_MASK;
    }

    private static int distance(int first, int last) {
        return (last - first) & SEQUENCE_MASK;
    }

    private static final class Segment {
        private final int     offset;
        private final int     length;
        private final long    firstSentAt;
        private       long    sentAt;
        private       boolean retransmitted;
        private       boolean reportedLost;

        private Segment(int offset, int length, long sentAt) {
            this.offset = offset;
            this.length = length;
            this.firstSentAt = sentAt;
            this.sentAt = sentAt;
        }
    }

    interface DropWriter {
        void send(int first, int last) throws IOException;
    }

    interface PacketWriter {
        boolean send(int sequence, byte[] data, int offset, int length) throws IOException;
    }
}
