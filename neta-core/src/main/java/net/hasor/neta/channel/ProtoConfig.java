/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
/**
 * Per-layer capacity configuration for the protocol stack.
 * <ul>
 *  <li>{@code rcvSlotSize} - maximum number of elements in the RCV endpoint queue</li>
 *  <li>{@code sndSlotSize} - maximum number of elements in the SND endpoint queue</li>
 *  <li>each unset direction inherits the main pipeline default from {@link SoConfig}</li>
 * </ul>
 * <p>Each {@link ProtoDuplex} layer may have its own {@code ProtoConfig}. Use {@link #DEFAULT}
 * to inherit both limits. Set either limit to {@code -1} to explicitly allow unlimited messages.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see ProtoDuplex
 */
public class ProtoConfig {
    /** Immutable configuration with no node overrides. */
    public static final ProtoConfig DEFAULT = new ProtoConfig() {
        @Override
        public void setRcvSlotSize(int rcvSlotSize) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setSndSlotSize(int sndSlotSize) {
            throw new UnsupportedOperationException();
        }
    };

    private Integer rcvSlotSize;
    private Integer sndSlotSize;

    /** Return the inbound override, or {@code -1} if unset. */
    public int getRcvSlotSize() {
        return rcvSlotSize(-1);
    }

    int rcvSlotSize(int fallback) {
        return this.rcvSlotSize == null ? fallback : this.rcvSlotSize;
    }

    /**
     * Set the inbound queue capacity, where {@code -1} means unbounded.
     * TCP starts the next read when the first receive queue has a slot for the input.
     */
    public void setRcvSlotSize(int rcvSlotSize) {
        this.rcvSlotSize = rcvSlotSize;
    }

    /** Return the outbound override, or {@code -1} if unset. */
    public int getSndSlotSize() {
        return sndSlotSize(-1);
    }

    int sndSlotSize(int fallback) {
        return this.sndSlotSize == null ? fallback : this.sndSlotSize;
    }

    /** Set the outbound queue capacity, where {@code -1} means unbounded. */
    public void setSndSlotSize(int sndSlotSize) {
        this.sndSlotSize = sndSlotSize;
    }
}
