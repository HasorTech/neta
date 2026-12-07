/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.frame.codec;
import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import net.hasor.neta.channel.transport.quic.QuicFrameType;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;

/** Wire encoding and decoding for ACK and ACK_ECN frames. */
public final class QuicAckFrames {
    private QuicAckFrames() {
    }

    public static List<long[]> decodeRanges(byte[] data, int pos) {
        return decode(data, pos, false).getRanges();
    }

    public static QuicAckFrame decode(byte[] data, int pos, boolean ecn) {
        List<long[]> ranges = new ArrayList<>();
        long[] tmp = QuicVarInt.decode(data, pos);
        long largestAcked = tmp[0];
        pos += (int) tmp[1];

        tmp = QuicVarInt.decode(data, pos);
        long encodedDelay = tmp[0];
        pos += (int) tmp[1];

        tmp = QuicVarInt.decode(data, pos);
        long ackRangeCount = tmp[0];
        pos += (int) tmp[1];

        tmp = QuicVarInt.decode(data, pos);
        long firstAckRange = tmp[0];
        pos += (int) tmp[1];

        // First range: [largestAcked - firstAckRange, largestAcked]
        long rangeHigh = largestAcked;
        if (firstAckRange > largestAcked) {
            throw new IllegalArgumentException("First ACK range exceeds largest acknowledged");
        }
        long rangeLow = largestAcked - firstAckRange;
        ranges.add(new long[] { rangeLow, rangeHigh });

        long smallest = rangeLow;
        for (long i = 0; i < ackRangeCount; i++) {
            tmp = QuicVarInt.decode(data, pos);
            long gap = tmp[0];
            pos += (int) tmp[1];

            tmp = QuicVarInt.decode(data, pos);
            long ackRange = tmp[0];
            pos += (int) tmp[1];

            rangeHigh = smallest - gap - 2;
            if (rangeHigh < ackRange) {
                throw new IllegalArgumentException("ACK range extends below packet zero");
            }
            rangeLow = rangeHigh - ackRange;
            ranges.add(new long[] { rangeLow, rangeHigh });
            smallest = rangeLow;
        }

        long ect0Count = 0;
        long ect1Count = 0;
        long ceCount = -1;
        if (ecn) {
            tmp = QuicVarInt.decode(data, pos);
            ect0Count = tmp[0];
            pos += (int) tmp[1];
            tmp = QuicVarInt.decode(data, pos);
            ect1Count = tmp[0];
            pos += (int) tmp[1];
            tmp = QuicVarInt.decode(data, pos);
            pos += (int) tmp[1];
            ceCount = tmp[0];
        }
        return new QuicAckFrame(ranges, encodedDelay, ect0Count, ect1Count, ceCount, pos);
    }

    public static byte[] encode(NavigableMap<Long, Long> ranges, long encodedDelay) {
        var entries = ranges.descendingMap().entrySet().iterator();
        if (!entries.hasNext()) {
            return null;
        }

        var highest = entries.next();
        int additional = ranges.size() - 1;
        long[] fields = new long[4 + 2 * additional];
        fields[0] = highest.getValue();
        fields[1] = encodedDelay;
        fields[2] = additional;
        fields[3] = highest.getValue() - highest.getKey();
        long previousLow = highest.getKey();
        int index = 4;
        while (entries.hasNext()) {
            var range = entries.next();
            fields[index++] = previousLow - range.getValue() - 2;
            fields[index++] = range.getValue() - range.getKey();
            previousLow = range.getKey();
        }

        int size = 1;
        for (long field : fields) {
            size += QuicVarInt.encodedLength(field);
        }
        byte[] frame = new byte[size];
        frame[0] = QuicFrameType.ACK;
        int pos = 1;
        for (long field : fields) {
            pos += QuicVarInt.encodeTo(frame, pos, field);
        }
        return frame;
    }
}
