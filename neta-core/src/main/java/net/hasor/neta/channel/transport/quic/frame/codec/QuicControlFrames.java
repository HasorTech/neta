/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.frame.codec;
import net.hasor.neta.channel.transport.quic.QuicFrameType;
import net.hasor.neta.channel.transport.quic.QuicVarInt;

/** Reads and writes CRYPTO and control frames carried by the handshake. */
public final class QuicControlFrames {
    private QuicControlFrames() {
    }

    public static byte[] buildCryptoFrame(long offset, byte[] data) {
        return buildCryptoFrame(offset, data, 0, data.length);
    }

    public static byte[] buildCryptoFrame(long offset, byte[] data, int start, int length) {
        byte[] frame = new byte[1 + QuicVarInt.encodedLength(offset) + QuicVarInt.encodedLength(length) + length];
        frame[0] = QuicFrameType.CRYPTO;
        int pos = 1 + QuicVarInt.encodeTo(frame, 1, offset);
        pos += QuicVarInt.encodeTo(frame, pos, length);
        System.arraycopy(data, start, frame, pos, length);
        return frame;
    }

    // ── QUIC Frame building utilities ──────────────────────────────────

    /** Builds an ACK frame containing only a single acknowledgment range according to RFC 9000 §19.3. */
    public static byte[] buildAckFrame(long largestAcked, long firstRange) {
        byte[] frame = new byte[3 + QuicVarInt.encodedLength(largestAcked) + QuicVarInt.encodedLength(firstRange)];
        frame[0] = QuicFrameType.ACK;
        int pos = 1 + QuicVarInt.encodeTo(frame, 1, largestAcked);
        // ACK delay and additional range count are both zero.
        QuicVarInt.encodeTo(frame, pos + 2, firstRange);
        return frame;
    }

    /** Builds a HANDSHAKE_DONE frame according to RFC 9000 §19.20. */
    public static byte[] buildHandshakeDoneFrame() {
        return QuicVarInt.encode(QuicFrameType.HANDSHAKE_DONE);
    }

    /**
     * Scans QUIC frames starting from the given offset and returns the first CRYPTO frame as
     * {cryptoOffset, dataPos, dataLength}; returns {@code null} if none is found.
     */
    public static long[] parseCryptoFrame(byte[] data, int offset) {
        int pos = offset;
        while (pos < data.length) {
            long[] typeResult = QuicVarInt.decode(data, pos);
            int frameType = (int) typeResult[0];
            pos += (int) typeResult[1];

            // Once a CRYPTO frame is found, parse offset and length and return immediately.
            if (frameType == QuicFrameType.CRYPTO) {
                long[] offsetResult = QuicVarInt.decode(data, pos);
                long cryptoOffset = offsetResult[0];
                pos += (int) offsetResult[1];
                long[] lengthResult = QuicVarInt.decode(data, pos);
                long dataLength = lengthResult[0];
                pos += (int) lengthResult[1];
                return new long[] { cryptoOffset, pos, dataLength };
            }

            // Zero-length frames: PADDING, PING.
            if (frameType == QuicFrameType.PADDING || frameType == QuicFrameType.PING) {
                continue;
            }

            // ACK / ACK_ECN, see RFC 9000 §19.3.
            if (frameType == QuicFrameType.ACK || frameType == QuicFrameType.ACK_ECN) {
                long[] tmp = QuicVarInt.decode(data, pos);
                pos += (int) tmp[1]; // Largest Acknowledged
                tmp = QuicVarInt.decode(data, pos);
                pos += (int) tmp[1]; // ACK Delay
                tmp = QuicVarInt.decode(data, pos);
                long rangeCount = tmp[0];
                pos += (int) tmp[1]; // ACK Range Count
                tmp = QuicVarInt.decode(data, pos);
                pos += (int) tmp[1]; // First ACK Range
                for (long i = 0; i < rangeCount; i++) {
                    tmp = QuicVarInt.decode(data, pos);
                    pos += (int) tmp[1]; // Gap
                    tmp = QuicVarInt.decode(data, pos);
                    pos += (int) tmp[1]; // ACK Range
                }
                if (frameType == QuicFrameType.ACK_ECN) {
                    for (int i = 0; i < 3; i++) {
                        tmp = QuicVarInt.decode(data, pos);
                        pos += (int) tmp[1]; // ECT(0), ECT(1), ECN-CE
                    }
                }
                continue;
            }

            // NEW_CONNECTION_ID, see RFC 9000 §19.15.
            if (frameType == QuicFrameType.NEW_CONNECTION_ID) {
                long[] tmp = QuicVarInt.decode(data, pos);
                pos += (int) tmp[1]; // Sequence Number
                tmp = QuicVarInt.decode(data, pos);
                pos += (int) tmp[1]; // Retire Prior To
                int cidLen = data[pos++] & 0xFF;
                pos += cidLen + 16; // Connection ID + Stateless Reset Token
                continue;
            }

            // CONNECTION_CLOSE / CONNECTION_CLOSE_APP, see RFC 9000 §19.19.
            if (frameType == QuicFrameType.CONNECTION_CLOSE || frameType == QuicFrameType.CONNECTION_CLOSE_APP) {
                long[] tmp = QuicVarInt.decode(data, pos);
                pos += (int) tmp[1]; // Error Code
                if (frameType == QuicFrameType.CONNECTION_CLOSE) {
                    tmp = QuicVarInt.decode(data, pos);
                    pos += (int) tmp[1]; // Frame Type
                }
                tmp = QuicVarInt.decode(data, pos);
                pos += (int) tmp[1] + (int) tmp[0]; // Reason Length + Reason
                continue;
            }

            // Unknown frame types cannot be sized reliably, so stop scanning here.
            break;
        }

        return null;
    }
}
