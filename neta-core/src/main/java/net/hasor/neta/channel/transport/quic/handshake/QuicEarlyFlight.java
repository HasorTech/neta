/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.handshake;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicDataFrames;

/** Owns the write keys and committed payload offset of one client 0-RTT flight. */
public final class QuicEarlyFlight {
    private final byte[]   payload;
    private final boolean  datagram;
    private final long     streamId;
    private final boolean  fin;
    private       byte[][] keys;
    private       int      sent;
    private       boolean  complete;

    public QuicEarlyFlight(byte[] payload, boolean datagram, long streamId, boolean fin) {
        this.payload = payload;
        this.datagram = datagram;
        this.streamId = streamId;
        this.fin = fin;
    }

    public void useKeys(byte[][] keys) {
        this.keys = keys;
    }

    public void discardKeys() {
        if (this.keys != null) {
            for (byte[] key : this.keys) {
                if (key != null) {
                    Arrays.fill(key, (byte) 0);
                }
            }
            this.keys = null;
        }
    }

    public int sentBytes() {
        return this.sent;
    }

    public boolean started() {
        return this.sent > 0 || this.complete;
    }

    public boolean isComplete() {
        return this.complete;
    }

    public void restart() {
        this.sent = 0;
        this.complete = false;
    }

    public void flush(int udpPayloadLimit, Sender sender) throws Exception {
        while (this.keys != null && !this.complete) {
            int capacity = this.datagram ? this.payload.length : QuicDataFrames.STREAM_CHUNK_SIZE;
            int length = Math.min(this.payload.length - this.sent, capacity);
            if (this.datagram && length > udpPayloadLimit) {
                return;
            }

            boolean last = this.sent + length == this.payload.length;
            byte[] frame = this.datagram ? QuicDataFrames.encodeDatagram(this.payload) : QuicDataFrames.encodeStream(this.streamId, this.sent, this.payload, this.sent, length, last && this.fin);
            if (!sender.send(frame, this.keys, this.datagram)) {
                return;
            }
            this.sent += length;
            this.complete = last;
        }
    }

    @FunctionalInterface
    public interface Sender {
        boolean send(byte[] frame, byte[][] keys, boolean datagram) throws Exception;
    }
}
