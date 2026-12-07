/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.frame;
import java.util.List;

/** Fields decoded from an ACK or ACK_ECN frame. */
public final class QuicAckFrame {
    private final List<long[]> ranges;
    private final long         encodedDelay;
    private final long         ect0Count;
    private final long         ect1Count;
    private final long         ceCount;
    private final int          end;

    public QuicAckFrame(List<long[]> ranges, long encodedDelay, long ect0Count, long ect1Count, long ceCount, int end) {
        this.ranges = ranges;
        this.encodedDelay = encodedDelay;
        this.ect0Count = ect0Count;
        this.ect1Count = ect1Count;
        this.ceCount = ceCount;
        this.end = end;
    }

    public List<long[]> getRanges() {
        return this.ranges;
    }

    public long getEct0Count() {
        return this.ect0Count;
    }

    public long getEct1Count() {
        return this.ect1Count;
    }

    public long getCeCount() {
        return this.ceCount;
    }

    public int getEnd() {
        return this.end;
    }

    public long delayMicros(int exponent) {
        return this.encodedDelay > (Long.MAX_VALUE >> exponent) ? Long.MAX_VALUE : this.encodedDelay << exponent;
    }
}
