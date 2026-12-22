package net.hasor.neta.channel.transport.udt;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufHolder;

/** A complete message with the order flag carried by UDT4. Owns its payload buffer. */
public final class UdtMessage implements ByteBufHolder {
    static final  int     FIRST             = 0x80000000;
    static final  int     LAST              = 0x40000000;
    static final  int     ORDERED           = 0x20000000;
    static final  int     MESSAGE_MASK      = 0x1fffffff;
    static final  int     MAX_MESSAGE_BYTES = 4 * 1024 * 1024;
    private final ByteBuf byteBuf;
    private final boolean ordered;
    private final int     timeToLiveMs;
    private final long    deadline;

    private UdtMessage(ByteBuf byteBuf, boolean ordered, int timeToLiveMs) {
        this.byteBuf = Objects.requireNonNull(byteBuf, "byteBuf");
        this.ordered = ordered;
        this.timeToLiveMs = timeToLiveMs;
        this.deadline = timeToLiveMs >= 0 ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeToLiveMs) : 0;
    }

    public static UdtMessage of(ByteBuf byteBuf, boolean ordered) {
        return new UdtMessage(byteBuf, ordered, -1);
    }

    /** A finite lifetime starts at creation and includes time spent waiting to write. */
    public static UdtMessage of(ByteBuf byteBuf, boolean ordered, int timeToLiveMs) {
        if (timeToLiveMs < -1) {
            throw new IllegalArgumentException("UDT message TTL must be -1 or nonnegative");
        }
        return new UdtMessage(byteBuf, ordered, timeToLiveMs);
    }

    public int getTimeToLiveMs() {
        return this.timeToLiveMs;
    }

    long deadline() {
        return this.deadline;
    }

    @Override
    public ByteBuf content() {
        return this.byteBuf;
    }

    public boolean isOrdered() {
        return this.ordered;
    }

    @Override
    public void release() {
        this.byteBuf.release();
    }
}
