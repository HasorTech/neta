/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real;
import net.hasor.neta.channel.transport.quic.QuicVarInt;

/** Reads the trigger from the authenticated payload of packets carrying only a close and padding. */
public final class KwikTransportCloseTrace {
    private final ThreadLocal<Long> trigger = new ThreadLocal<>();

    public void decrypted(String label, byte[] payload) {
        if (!"Decrypted payload".equals(label)) {
            return;
        }
        trigger.remove();
        int pos = 0;
        while (pos < payload.length && payload[pos] == 0) {
            pos++;
        }
        if (pos < payload.length && payload[pos++] == 0x1c) {
            long[] error = QuicVarInt.decode(payload, pos);
            trigger.set(QuicVarInt.decode(payload, pos + (int) error[1])[0]);
        }
    }

    public Long takeTrigger() {
        Long frameType = trigger.get();
        trigger.remove();
        return frameType;
    }
}
