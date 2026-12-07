/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.frame.codec;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicException;
import net.hasor.neta.channel.transport.quic.QuicFrameType;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.channel.transport.quic.frame.QuicStreamFrame;

/** Encodes the application frames shared by 0-RTT and 1-RTT sends. */
public final class QuicDataFrames {
    /** Local STREAM payload target, leaving room for the packet and frame headers at 1200 bytes. */
    public static final int STREAM_CHUNK_SIZE = 1000;

    private QuicDataFrames() {
    }

    public static byte[] encodeStream(long streamId, long offset, byte[] data, int from, int length, boolean fin) {
        int type = QuicFrameType.STREAM_BASE | QuicFrameType.STREAM_LEN_BIT;
        if (fin) {
            type |= QuicFrameType.STREAM_FIN_BIT;
        }
        if (offset > 0) {
            type |= QuicFrameType.STREAM_OFF_BIT;
        }

        int headerLength = 1 + QuicVarInt.encodedLength(streamId) + QuicVarInt.encodedLength(length);
        if (offset > 0) {
            headerLength += QuicVarInt.encodedLength(offset);
        }
        byte[] frame = new byte[headerLength + length];
        frame[0] = (byte) type;
        int pos = 1 + QuicVarInt.encodeTo(frame, 1, streamId);
        if (offset > 0) {
            pos += QuicVarInt.encodeTo(frame, pos, offset);
        }
        pos += QuicVarInt.encodeTo(frame, pos, length);
        if (length > 0) {
            System.arraycopy(data, from, frame, pos, length);
        }
        return frame;
    }

    public static QuicStreamFrame decodeStream(byte[] data, int pos, int frameType) throws QuicException {
        // Parse Stream ID
        long[] sidResult = QuicVarInt.decode(data, pos);
        long streamId = sidResult[0];
        pos += (int) sidResult[1];

        // Parse Offset (if OFF bit set)
        long offset = 0;
        if (QuicFrameType.streamOff(frameType)) {
            long[] offResult = QuicVarInt.decode(data, pos);
            offset = offResult[0];
            pos += (int) offResult[1];
        }

        // Parse Length (if LEN bit set) or consume remaining
        int dataLength;
        if (QuicFrameType.streamLen(frameType)) {
            long[] lenResult = QuicVarInt.decode(data, pos);
            pos += (int) lenResult[1];
            if (lenResult[0] > data.length - pos) {
                throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Truncated STREAM data");
            }
            dataLength = (int) lenResult[0];
        } else {
            dataLength = data.length - pos;
        }

        boolean fin = QuicFrameType.streamFin(frameType);

        if (offset + dataLength > (1L << 62) - 1) {
            throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "STREAM end exceeds the QUIC offset limit");
        }

        return new QuicStreamFrame(streamId, offset, pos, dataLength, fin);
    }

    public static byte[] encodeDatagram(byte[] data) {
        if (data.length == 0) {
            return new byte[] { QuicFrameType.DATAGRAM };
        }

        int header = 1 + QuicVarInt.encodedLength(data.length);
        byte[] frame = new byte[header + data.length];
        frame[0] = QuicFrameType.DATAGRAM_LEN;
        QuicVarInt.encodeTo(frame, 1, data.length);
        System.arraycopy(data, 0, frame, header, data.length);
        return frame;
    }
}
