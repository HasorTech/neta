/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import net.hasor.cobble.function.Release;
import net.hasor.cobble.ref.RecycleObjectPool;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * QUIC stream fragment delivered on a stream subchannel or on the connection in {@link QuicChannelMode#CHANNEL} mode.
 * <p>
 * Ownership follows the standard Neta rule: whoever consumes a received {@link QuicMessage}
 * must call {@link #release()} after finishing with it. For outbound messages submitted through
 * {@code NetChannel.sendData(...)}, the framework releases the message automatically after the
 * send completes or fails.
 * @author 赵永春 (zyc@hasor.net)
 */
public class QuicMessage implements Release {
    private static final RecycleObjectPool<QuicMessage> RECYCLER = new RecycleObjectPool<>(//
            QuicMessage::new, message -> message.priority = 3, QuicMessage::onRecycle);
    private              long                           streamId;
    private              ByteBuf                        byteBuf;
    private              boolean                        fin;
    private              int                            priority;
    private              boolean                        earlyData;

    private QuicMessage() {
    }

    private void onRecycle() {
        if (this.byteBuf != null) {
            this.byteBuf.release();
            this.byteBuf = null;
        }
    }

    /**
     * Creates a non-terminal QUIC message.
     */
    public static QuicMessage of(long streamId, ByteBuf byteBuf) {
        return of(streamId, byteBuf, false);
    }

    /**
     * Creates a QUIC message with explicit FIN metadata.
     */
    public static QuicMessage of(long streamId, ByteBuf byteBuf, boolean fin) {
        return received(streamId, byteBuf, fin, false);
    }

    static QuicMessage received(long streamId, ByteBuf byteBuf, boolean fin, boolean earlyData) {
        QuicMessage message = RECYCLER.get();
        message.earlyData = earlyData;
        message.streamId = streamId;
        message.byteBuf = byteBuf;
        message.fin = fin;
        return message;
    }

    /**
     * Returns the stream identifier.
     */
    public long streamId() {
        return this.streamId;
    }

    /**
     * Returns the message body.
     */
    public ByteBuf content() {
        return this.byteBuf;
    }

    /**
     * Alias of {@link #content()} for consistency with SCTP message APIs.
     */
    public ByteBuf getByteBuf() {
        return this.byteBuf;
    }

    /**
     * Returns whether this message carries the terminal FIN signal for the stream.
     */
    public boolean isFin() {
        return this.fin;
    }

    /** Whether this received fragment was authenticated with 0-RTT keys. */
    public boolean is0RTT() {
        return this.earlyData;
    }

    /** Creates an outbound fragment addressed by its stream subchannel. */
    public static QuicMessage of(ByteBuf content, boolean fin) {
        return of(-1, content, fin);
    }

    /** Sets this write's relative stream priority (0 highest, 7 lowest). */
    public QuicMessage withPriority(int priority) {
        if (priority < 0 || priority > 7) {
            throw new IllegalArgumentException("QUIC stream priority must be in 0..7");
        }
        this.priority = priority;
        return this;
    }

    /** Returns this write's relative stream priority. */
    public int priority() {
        return this.priority;
    }

    /**
     * Returns whether the associated stream is bidirectional.
     */
    public boolean isBidi() {
        return this.streamId >= 0 && (this.streamId & 0x02) == 0;
    }

    /**
     * Returns whether the associated stream is unidirectional.
     */
    public boolean isUni() {
        return this.streamId >= 0 && (this.streamId & 0x02) != 0;
    }

    @Override
    public void release() {
        RECYCLER.recycle(this);
    }
}
