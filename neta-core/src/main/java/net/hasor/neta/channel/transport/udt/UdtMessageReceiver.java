package net.hasor.neta.channel.transport.udt;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BooleanSupplier;

/** Collects message fragments independently of the cumulative packet acknowledgement. */
final class UdtMessageReceiver {
    private static final int MAX_BUFFERED_BYTES = 2 * UdtMessage.MAX_MESSAGE_BYTES;

    private final Map<Integer, Assembly> messages = new LinkedHashMap<>();
    private final int                    packetCapacity;
    private       int                    bufferedBytes;

    UdtMessageReceiver(int packetCapacity) {
        this.packetCapacity = packetCapacity;
    }

    int credit() {
        int slots = UdtReceiveWindow.CAPACITY - this.messages.size();
        if (slots == 0 && this.messages.values().stream().anyMatch(message -> !message.complete())) {
            // Permit an incomplete message to receive its missing fragments.
            slots = 2;
        }
        return Math.min(slots, (MAX_BUFFERED_BYTES - this.bufferedBytes) / this.packetCapacity);
    }

    boolean hasPendingDelivery(int nextExpected) {
        return this.messages.values().stream().anyMatch(message -> message.mayDeliver(nextExpected));
    }

    boolean canReceive(int flags) {
        return this.messages.size() < UdtReceiveWindow.CAPACITY || this.messages.containsKey(flags & UdtMessage.MESSAGE_MASK);
    }

    void receive(int sequence, int flags, ByteBuffer payload) throws IOException {
        int number = flags & UdtMessage.MESSAGE_MASK;
        boolean ordered = (flags & UdtMessage.ORDERED) != 0;
        Assembly message = this.messages.get(number);
        if (message == null) {
            if (this.messages.size() >= UdtReceiveWindow.CAPACITY) {
                throw new IOException("Too many incomplete UDT messages");
            }
            message = new Assembly(ordered);
            this.messages.put(number, message);
        }

        int length = payload.remaining();
        if (message.ordered != ordered || message.size > UdtMessage.MAX_MESSAGE_BYTES - length || this.bufferedBytes > MAX_BUFFERED_BYTES - length) {
            throw new IOException("Invalid or oversized UDT message");
        }
        if ((flags & UdtMessage.FIRST) != 0) {
            if (message.first >= 0)
                throw new IOException("Duplicate beginning of UDT message");
            message.first = sequence;
        }
        if ((flags & UdtMessage.LAST) != 0) {
            if (message.last >= 0)
                throw new IOException("Duplicate end of UDT message");
            message.last = sequence;
        }
        byte[] bytes = new byte[length];
        payload.get(bytes);
        message.fragments.put(sequence, bytes);
        message.size += length;
        this.bufferedBytes += length;
    }

    void drop(int number, int lastDroppedSequence) {
        Assembly message = this.messages.get(number);
        if (message == null)
            return;

        // Message numbers wrap independently of packet numbers. A delayed notice for
        // an earlier use of the same message number must not discard newer fragments.
        boolean belongedToDrop = message.fragments.keySet().stream().anyMatch(sequence -> distance(sequence, lastDroppedSequence) < 1 << 30);
        if (belongedToDrop) {
            this.messages.remove(number);
            this.bufferedBytes -= message.size;
        }
    }

    void drain(int nextExpected, BooleanSupplier canDeliver, MessageDelivery delivery) throws IOException {
        while (canDeliver.getAsBoolean()) {
            Integer ready = null;
            Assembly selected = null;
            for (var entry : this.messages.entrySet()) {
                Assembly message = entry.getValue();
                if (!message.mayDeliver(nextExpected))
                    continue;
                if (selected == null || distance(message.first, selected.first) < 1 << 30) {
                    ready = entry.getKey();
                    selected = message;
                }
            }
            if (selected == null)
                return;
            var body = ByteBuffer.allocate(selected.size);
            for (int sequence = selected.first; ; sequence = (sequence + 1) & Integer.MAX_VALUE) {
                byte[] fragment = selected.fragments.get(sequence);
                if (fragment == null)
                    throw new IOException("Inconsistent UDT message sequence range");
                body.put(fragment);
                if (sequence == selected.last)
                    break;
            }
            this.messages.remove(ready);
            this.bufferedBytes -= selected.size;
            delivery.deliver(body.flip(), selected.ordered);
        }
    }

    void clear() {
        this.messages.clear();
        this.bufferedBytes = 0;
    }

    private static int distance(int first, int last) {
        return (last - first) & Integer.MAX_VALUE;
    }

    private static final class Assembly {
        private final boolean              ordered;
        private final Map<Integer, byte[]> fragments = new HashMap<>();
        private       int                  first     = -1;
        private       int                  last      = -1;
        private       int                  size;

        private boolean complete() {
            return this.first >= 0 && this.last >= 0 && this.fragments.size() - 1 == distance(this.first, this.last);
        }

        private boolean mayDeliver(int nextExpected) {
            int progress = distance(this.last, nextExpected);
            return complete() && (!this.ordered || (progress > 0 && progress < 1 << 30));
        }

        private Assembly(boolean ordered) {
            this.ordered = ordered;
        }
    }

    interface MessageDelivery {
        void deliver(ByteBuffer data, boolean ordered);
    }
}
