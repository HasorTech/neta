package net.hasor.neta.channel.transport.quic;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufHolder;

/** One unreliable QUIC DATAGRAM write with its relative send priority. */
public final class QuicDatagramMessage implements ByteBufHolder {
    private       ByteBuf content;
    private final boolean earlyData;
    private       int     priority = 3;

    QuicDatagramMessage(ByteBuf content, boolean earlyData) {
        if (content == null) {
            throw new NullPointerException("content");
        }
        this.content = content;
        this.earlyData = earlyData;
    }

    public static QuicDatagramMessage of(ByteBuf content) {
        return new QuicDatagramMessage(content, false);
    }

    public QuicDatagramMessage withPriority(int priority) {
        if (priority < 0 || priority > 7) {
            throw new IllegalArgumentException("QUIC DATAGRAM priority must be in 0..7");
        }
        this.priority = priority;
        return this;
    }

    /** Returns whether this received datagram was authenticated with 0-RTT keys. */
    public boolean is0RTT() {
        return this.earlyData;
    }

    public int priority() {
        return this.priority;
    }

    @Override
    public ByteBuf content() {
        return this.content;
    }

    @Override
    public void release() {
        ByteBuf previous = this.content;
        this.content = null;
        if (previous != null) {
            previous.release();
        }
    }
}
