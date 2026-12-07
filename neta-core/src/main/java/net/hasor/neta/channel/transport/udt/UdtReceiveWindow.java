package net.hasor.neta.channel.transport.udt;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntSupplier;

/** Reassembles stream packets and retains bounded loss, timing, and ACK history. */
final class UdtReceiveWindow {
    static final         int                        CAPACITY             = 128;
    private static final int                        MASK                 = Integer.MAX_VALUE;
    private static final int                        SAMPLE_COUNT         = 16;
    private static final long                       SYN_NANOS            = 10_000_000;
    private static final long                       MAX_RTT_NANOS        = 4_000_000_000L;
    //
    private final        IntSupplier                messageCredit;
    private final        ArrayDeque<byte[]>         ready                = new ArrayDeque<>();
    private final        Map<Integer, byte[]>       reordered            = new HashMap<>();
    private final        int[]                      ackSerials           = new int[CAPACITY];
    private final        int[]                      ackCredits           = new int[CAPACITY];
    private final        int[]                      ackNumbers           = new int[CAPACITY];
    private final        long[]                     ackTimes             = new long[CAPACITY];
    private final        long[]                     arrivals             = new long[SAMPLE_COUNT];
    private final        long[]                     pairs                = new long[SAMPLE_COUNT];
    private              int                        arrivalIndex;
    private              int                        pairIndex;
    private              int                        lastPacket           = -1;
    private              long                       lastPacketTime;
    private              int                        serial;
    private              int                        expected;
    private              int                        confirmed;
    private              int                        confirmedSerial;
    private              int                        confirmedCredit      = CAPACITY;
    private              int                        highestAhead;
    private              int                        lastAdvertised       = -1;
    private              int                        lastAdvertisedCredit = CAPACITY;
    private              long                       lastAck;
    private final        Map<Integer, LossFeedback> losses               = new HashMap<>();
    private              long                       rtt                  = 100_000_000;
    private              long                       variance             = 50_000_000;

    UdtReceiveWindow(int sequence) {
        this(sequence, () -> CAPACITY);
    }

    UdtReceiveWindow(int sequence, IntSupplier messageCredit) {
        this.messageCredit = messageCredit;
        this.expected = sequence;
        this.confirmed = sequence;
        Arrays.fill(this.ackSerials, -1);
    }

    int expected() {
        return this.expected;
    }

    int credit() {
        return Math.min(this.messageCredit.getAsInt(), CAPACITY - this.reordered.size() - this.ready.size());
    }

    boolean recognizes(int sequence) {
        int ahead = (sequence - this.expected) & MASK;
        return ahead < CAPACITY || ahead > MASK - CAPACITY;
    }

    boolean canAccept(int sequence) {
        int distance = (sequence - this.expected) & MASK;
        // Leave room for the first gap so buffered later packets cannot prevent progress.
        return distance < CAPACITY && !this.reordered.containsKey(sequence) && credit() > (distance == 0 ? 0 : 1);
    }

    boolean accept(int sequence, ByteBuffer payload, long now, BooleanSupplier mayDeliver, Consumer<ByteBuffer> deliver) {
        if (!canAccept(sequence))
            return false;
        int distance = (sequence - this.expected) & MASK;

        if (this.lastPacket >= 0) {
            long interval = Math.max(1, now - this.lastPacketTime);
            this.arrivals[this.arrivalIndex++ & (SAMPLE_COUNT - 1)] = interval;
            if ((sequence & 15) == 1 && ((sequence - this.lastPacket) & MASK) == 1) {
                this.pairs[this.pairIndex++ & (SAMPLE_COUNT - 1)] = interval;
            }
        }
        this.lastPacket = sequence;
        this.lastPacketTime = now;
        this.losses.remove(sequence);

        if (distance == 0) {
            advance(payload, mayDeliver, deliver);
            byte[] next;
            while ((next = this.reordered.remove(this.expected)) != null) {
                advance(ByteBuffer.wrap(next), mayDeliver, deliver);
            }
            return false;
        }

        byte[] copy = new byte[payload.remaining()];
        payload.get(copy);
        boolean newGap = addGapsBefore(distance);
        this.reordered.put(sequence, copy);
        this.highestAhead = Math.max(this.highestAhead, distance);
        return newGap;
    }

    boolean skipMessagePackets(int first, int last) {
        int span = (last - first) & MASK;
        if (first < 0 || last < 0 || span >= 1 << 24)
            return false;
        int past = (this.expected - first) & MASK;
        if (past <= span) {
            int skipped = span - past + 1;
            this.reordered.keySet().removeIf(sequence -> ((sequence - first) & MASK) <= span);
            this.losses.keySet().removeIf(sequence -> ((sequence - first) & MASK) <= span);
            this.expected = (last + 1) & MASK;
            this.highestAhead = Math.max(0, this.highestAhead - skipped);
            while (this.reordered.remove(this.expected) != null) {
                this.expected = (this.expected + 1) & MASK;
                this.highestAhead = Math.max(0, this.highestAhead - 1);
            }
        } else {
            int ahead = (first - this.expected) & MASK;
            if (ahead >= 1 << 30)
                return true; // Already acknowledged.
            if (ahead >= CAPACITY || span >= CAPACITY - ahead)
                return false;
            addGapsBefore(ahead);
            byte[] dropped = new byte[0];
            for (int i = 0; i <= span; i++) {
                int sequence = (first + i) & MASK;
                this.reordered.putIfAbsent(sequence, dropped);
                this.losses.remove(sequence);
            }
            this.highestAhead = Math.max(this.highestAhead, ahead + span);
        }
        return true;
    }

    private void advance(ByteBuffer data, BooleanSupplier mayDeliver, Consumer<ByteBuffer> deliver) {
        this.expected = (this.expected + 1) & MASK;
        this.highestAhead = Math.max(0, this.highestAhead - 1);
        if (this.ready.isEmpty() && mayDeliver.getAsBoolean()) {
            deliver.accept(data);
        } else {
            byte[] copy = new byte[data.remaining()];
            data.get(copy);
            this.ready.addLast(copy);
        }
    }

    boolean hasPendingDelivery() {
        return !this.ready.isEmpty();
    }

    void drain(BooleanSupplier mayDeliver, Consumer<ByteBuffer> deliver) {
        while (!this.ready.isEmpty() && mayDeliver.getAsBoolean()) {
            deliver.accept(ByteBuffer.wrap(this.ready.removeFirst()));
        }
    }

    boolean needsFeedback() {
        return this.expected != this.confirmed || credit() != this.confirmedCredit || !this.reordered.isEmpty();
    }

    boolean ackDue(long now) {
        int credit = credit();
        return (this.expected != this.confirmed || credit != this.confirmedCredit) && (this.expected != this.lastAdvertised || credit != this.lastAdvertisedCredit || now - this.lastAck >= Math.max(SYN_NANOS, 2 * this.rtt));
    }

    int recordAck(long now) {
        this.serial = (this.serial + 1) & MASK;
        int slot = this.serial & (CAPACITY - 1);
        this.ackSerials[slot] = this.serial;
        this.ackNumbers[slot] = this.expected;
        this.ackCredits[slot] = credit();
        this.ackTimes[slot] = now;
        this.lastAdvertised = this.expected;
        this.lastAdvertisedCredit = this.ackCredits[slot];
        this.lastAck = now;
        return this.serial;
    }

    boolean acknowledgeAck(int ackSerial, long now) {
        int slot = ackSerial & (CAPACITY - 1);
        if (ackSerial < 0 || this.ackSerials[slot] != ackSerial)
            return false;
        int ack = this.ackNumbers[slot];
        int progress = (ackSerial - this.confirmedSerial) & MASK;
        if (progress > 0 && progress < 1 << 30) {
            this.confirmed = ack;
            this.confirmedSerial = ackSerial;
            this.confirmedCredit = this.ackCredits[slot];
        }
        this.ackSerials[slot] = -1;
        long sample = Math.max(1, Math.min(MAX_RTT_NANOS, now - this.ackTimes[slot]));
        this.variance = (3 * this.variance + Math.abs(this.rtt - sample)) / 4;
        this.rtt = (7 * this.rtt + sample) / 8;
        return true;
    }

    int[] ackFields() {
        return new int[] { this.expected, (int) (this.rtt / 1000), (int) (this.variance / 1000), credit(), estimate(this.arrivals, true), estimate(this.pairs, false) };
    }

    private boolean addGapsBefore(int distance) {
        int first = this.reordered.isEmpty() ? 0 : this.highestAhead + 1;
        for (int i = first; i < distance; i++) {
            int sequence = (this.expected + i) & MASK;
            this.losses.putIfAbsent(sequence, new LossFeedback());
        }
        return first < distance;
    }

    boolean nakDue(long now) {
        return this.losses.values().stream().anyMatch(loss -> loss.due(now, this.rtt));
    }

    int[] lossReport(long now) {
        int[] encoded = new int[CAPACITY];
        int count = 0;
        int offset = 0;
        while (offset < this.highestAhead) {
            int first = (this.expected + offset) & MASK;
            LossFeedback loss = this.losses.get(first);
            if (loss == null || !loss.due(now, this.rtt)) {
                ++offset;
                continue;
            }
            int start = offset;
            do {
                loss.reported(now);
                ++offset;
                loss = this.losses.get((this.expected + offset) & MASK);
            } while (offset < this.highestAhead && loss != null && loss.due(now, this.rtt));
            if (offset - start > 1) {
                encoded[count++] = first | Integer.MIN_VALUE;
                encoded[count++] = (this.expected + offset - 1) & MASK;
            } else {
                encoded[count++] = first;
            }
        }
        return Arrays.copyOf(encoded, count);
    }

    private static final class LossFeedback {
        private int  reports;
        private long lastReported;

        private boolean due(long now, long rtt) {
            return this.reports == 0 || now - this.lastReported >= Math.max(SYN_NANOS, (2L + this.reports) * rtt);
        }

        private void reported(long now) {
            this.lastReported = now;
            this.reports = Math.min(30, this.reports + 1);
        }
    }

    void clear() {
        this.reordered.clear();
        this.ready.clear();
        this.losses.clear();
    }

    private static int estimate(long[] samples, boolean filter) {
        long[] sorted = samples.clone();
        Arrays.sort(sorted);
        long median = sorted[SAMPLE_COUNT / 2];
        if (median == 0)
            return 0;
        if (!filter)
            return (int) (1_000_000_000 / median);
        long total = 0;
        int count = 0;
        for (long sample : sorted) {
            if (sample > 0 && sample >= median / 8 && sample <= median * 8) {
                total += sample;
                count++;
            }
        }
        return count > SAMPLE_COUNT / 2 ? (int) (count * 1_000_000_000L / total) : 0;
    }
}
