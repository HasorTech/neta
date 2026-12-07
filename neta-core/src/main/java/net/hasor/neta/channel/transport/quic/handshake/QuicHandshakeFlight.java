/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.handshake;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Collection;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;

/** Owns outgoing CRYPTO offsets and unsent/retransmittable handshake frames. */
public final class QuicHandshakeFlight {
    private final ArrayDeque<HandshakeSend> frames = new ArrayDeque<>();
    private       long                      initialCryptoSendOffset;

    public void enqueue(int level, byte[] frame) {
        for (HandshakeSend pending : this.frames) {
            if (pending.level == level && pending.frame == frame) {
                return;
            }
        }
        this.frames.addLast(new HandshakeSend(level, frame));
    }

    public void enqueueCrypto(int level, boolean initial, byte[] data, int budget) throws IOException {
        long startOffset = initial ? this.initialCryptoSendOffset : 0;
        for (int offset = 0; offset < data.length; ) {
            // CRYPTO type, offset and up to two bytes of length at the base path MTU.
            int capacity = budget - 1 - QuicVarInt.encodedLength(startOffset + offset) - 2;
            if (capacity <= 0) {
                throw new IOException("QUIC Initial token leaves no room for CRYPTO on the handshake path");
            }
            int length = Math.min(capacity, data.length - offset);
            this.frames.addLast(new HandshakeSend(level, QuicControlFrames.buildCryptoFrame(startOffset + offset, data, offset, length)));
            offset += length;
        }
        if (initial) {
            this.initialCryptoSendOffset += data.length;
        }
    }

    public boolean flush(Sender sender) throws Exception {
        boolean sent = false;
        while (!this.frames.isEmpty()) {
            HandshakeSend pending = this.frames.peekFirst();
            if (!sender.send(pending.level, pending.frame)) {
                break;
            }
            this.frames.removeFirst();
            sent = true;
        }
        return sent;
    }

    public void acknowledge(int level, byte[] frame) {
        this.frames.removeIf(pending -> pending.level == level && pending.frame == frame);
    }

    public void acknowledge(int level, Collection<byte[]> acknowledged) {
        this.frames.removeIf(pending -> pending.level == level && acknowledged.contains(pending.frame));
    }

    public long queuedBytes() {
        long bytes = 0;
        for (HandshakeSend pending : this.frames) {
            bytes += pending.frame.length;
        }
        return bytes;
    }

    public void discard(int level) {
        this.frames.removeIf(pending -> pending.level == level);
    }

    public void clear() {
        this.frames.clear();
    }

    public void restartInitialCrypto() {
        this.initialCryptoSendOffset = 0;
    }

    @FunctionalInterface
    public interface Sender {
        boolean send(int level, byte[] frame) throws Exception;
    }

    private record HandshakeSend(int level, byte[] frame) {
    }
}
