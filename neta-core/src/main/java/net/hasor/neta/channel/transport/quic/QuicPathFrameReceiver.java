/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Arrays;
import java.util.List;

/** Application-level frames that manage path identity, address tokens and reachability. */
final class QuicPathFrameReceiver {
    private final QuicChannelAsync        connection;
    private final QuicPaths               paths;
    private final QuicConnectionIdManager cids;

    QuicPathFrameReceiver(QuicChannelAsync connection, QuicPaths paths, QuicConnectionIdManager cids) {
        this.connection = connection;
        this.paths = paths;
        this.cids = cids;
    }

    /** Returns the offset of the next frame, or -1 for a type outside this family. */
    int receiveIfPresent(int type, byte[] payload, int pos, byte[] destinationCid, QuicPeerPath path) throws QuicException {
        switch (type) {
            case QuicFrameType.NEW_TOKEN:
                return receiveToken(payload, pos);
            case QuicFrameType.NEW_CONNECTION_ID:
                return receiveConnectionId(payload, pos);
            case QuicFrameType.RETIRE_CONNECTION_ID:
                return retireConnectionId(payload, pos, destinationCid);
            case QuicFrameType.PATH_CHALLENGE:
            case QuicFrameType.PATH_RESPONSE:
                return receivePathValidation(type, payload, pos, path);
            default:
                return -1;
        }
    }

    private int receiveToken(byte[] payload, int pos) throws QuicException {
        if (!connection.isClientMode()) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Client sent NEW_TOKEN");
        }
        long[] length;
        try {
            length = QuicVarInt.decode(payload, pos);
        } catch (IllegalArgumentException truncated) {
            throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Truncated NEW_TOKEN length");
        }
        pos += (int) length[1];
        if (length[0] == 0 || length[0] > payload.length - pos) {
            throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Invalid NEW_TOKEN length");
        }
        connection.getHandshake().rememberAddressToken(payload, pos, (int) length[0]);
        return pos + (int) length[0];
    }

    private int receiveConnectionId(byte[] payload, int pos) throws QuicException {
        List<byte[]> retireFrames;
        try {
            long[] sequence = QuicVarInt.decode(payload, pos);
            pos += (int) sequence[1];
            long[] retirePriorTo = QuicVarInt.decode(payload, pos);
            pos += (int) retirePriorTo[1];
            int length = payload[pos++] & 0xff;
            if (length < 1 || length > 20 || payload.length - pos < length + 16) {
                throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Invalid NEW_CONNECTION_ID length");
            }
            byte[] cid = Arrays.copyOfRange(payload, pos, pos + length);
            pos += length;
            byte[] token = Arrays.copyOfRange(payload, pos, pos + 16);
            pos += 16;
            synchronized (connection) {
                QuicAsyncChannelHandshake handshake = connection.getHandshake();
                synchronized (handshake) {
                    retireFrames = cids.onNewConnectionId(sequence[0], retirePriorTo[0], cid, token);
                    QuicPeerPath active = paths.active();
                    byte[] activeCid = cids.getActiveRemoteCid();
                    if (activeCid == null || active.needsCid) {
                        activeCid = cids.cidForPeerAddress(active.socket, active.local, active.address, true);
                        active.needsCid = activeCid == null;
                    }
                    if (activeCid != null) {
                        handshake.useRemoteApplicationCid(activeCid);
                    }
                }
            }
        } catch (IllegalArgumentException | IndexOutOfBoundsException truncated) {
            throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Truncated NEW_CONNECTION_ID");
        }
        for (byte[] frame : retireFrames) {
            connection.sendControlFrame(frame, null);
        }
        return pos;
    }

    private int retireConnectionId(byte[] payload, int pos, byte[] destinationCid) throws QuicException {
        try {
            long[] sequence = QuicVarInt.decode(payload, pos);
            byte[] replacement = cids.onRetireConnectionId(sequence[0], destinationCid);
            if (replacement != null) {
                connection.sendControlFrame(replacement, null);
            }
            return pos + (int) sequence[1];
        } catch (IllegalArgumentException truncated) {
            throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Truncated RETIRE_CONNECTION_ID");
        }
    }

    private int receivePathValidation(int type, byte[] payload, int pos, QuicPeerPath path) throws QuicException {
        boolean challenge = type == QuicFrameType.PATH_CHALLENGE;
        if (payload.length - pos < 8) {
            throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, challenge ? "Truncated PATH_CHALLENGE" : "Truncated PATH_RESPONSE");
        }
        byte[] data = Arrays.copyOfRange(payload, pos, pos + 8);
        if (challenge) {
            byte[] response = paths.active().budget.onPathChallenge(data);
            if (response != null) {
                connection.sendControlFrame(response, null, path);
            }
        } else {
            connection.handlePathResponse(data);
        }
        return pos + 8;
    }
}
