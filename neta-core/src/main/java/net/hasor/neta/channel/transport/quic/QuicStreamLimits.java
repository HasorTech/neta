/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import net.hasor.neta.channel.transport.quic.parameter.QuicLocalTransportParameters;

/** Negotiated stream counts and initial per-stream flow control (RFC 9000 §§4.1, 4.6). */
final class QuicStreamLimits {
    private final    QuicLocalTransportParameters localParameters;
    private volatile long                         peerBidi;
    private volatile long                         peerUni;
    private volatile long                         advertisedBidi;
    private volatile long                         advertisedUni;
    private volatile long                         peerStreamMaxDataBidiLocal;
    private volatile long                         peerStreamMaxDataBidiRemote;
    private volatile long                         peerStreamMaxDataUni;
    private          long                         blockedBidi = -1;
    private          long                         blockedUni  = -1;

    QuicStreamLimits(QuicInitConfigData peer, QuicLocalTransportParameters local) {
        this.localParameters = local;
        this.peerBidi = peer.getPeerMaxStreamsBidi();
        this.peerUni = peer.getPeerMaxStreamsUni();
        this.advertisedBidi = local.getBidiStreams();
        this.advertisedUni = local.getUniStreams();
        this.peerStreamMaxDataBidiLocal = peer.getPeerStreamMaxDataBidiLocal();
        this.peerStreamMaxDataBidiRemote = peer.getPeerStreamMaxDataBidiRemote();
        this.peerStreamMaxDataUni = peer.getPeerStreamMaxDataUni();
    }

    void updatePeerParameters(QuicInitConfigData peer) {
        raisePeerCount(true, peer.getPeerMaxStreamsBidi());
        raisePeerCount(false, peer.getPeerMaxStreamsUni());
        this.peerStreamMaxDataBidiLocal = Math.max(this.peerStreamMaxDataBidiLocal, peer.getPeerStreamMaxDataBidiLocal());
        this.peerStreamMaxDataBidiRemote = Math.max(this.peerStreamMaxDataBidiRemote, peer.getPeerStreamMaxDataBidiRemote());
        this.peerStreamMaxDataUni = Math.max(this.peerStreamMaxDataUni, peer.getPeerStreamMaxDataUni());
    }

    long peerCount(boolean bidi) {
        return bidi ? this.peerBidi : this.peerUni;
    }

    boolean raisePeerCount(boolean bidi, long count) {
        if (count <= peerCount(bidi)) {
            return false;
        }
        if (bidi) {
            this.peerBidi = count;
        } else {
            this.peerUni = count;
        }
        return true;
    }

    long advertisedCount(boolean bidi) {
        return bidi ? this.advertisedBidi : this.advertisedUni;
    }

    void advertised(boolean bidi, long count) {
        if (bidi) {
            this.advertisedBidi = Math.max(this.advertisedBidi, count);
        } else {
            this.advertisedUni = Math.max(this.advertisedUni, count);
        }
    }

    byte[] blockedFrame(boolean bidi, long limit) {
        if ((bidi ? this.blockedBidi : this.blockedUni) == limit) {
            return null;
        }
        byte[] frame = new byte[1 + QuicVarInt.encodedLength(limit)];
        frame[0] = (byte) (bidi ? QuicFrameType.STREAMS_BLOCKED_BIDI : QuicFrameType.STREAMS_BLOCKED_UNI);
        QuicVarInt.encodeTo(frame, 1, limit);
        if (bidi) {
            this.blockedBidi = limit;
        } else {
            this.blockedUni = limit;
        }
        return frame;
    }

    QuicStreamState newStream(long streamId, boolean locallyInitiated, boolean bidi) {
        long receiveLimit;
        if (bidi) {
            receiveLimit = locallyInitiated ? this.localParameters.getBidiLocalData() : this.localParameters.getBidiRemoteData();
        } else {
            receiveLimit = locallyInitiated ? 0 : this.localParameters.getUniData();
        }
        long sendLimit = bidi ? (locallyInitiated ? this.peerStreamMaxDataBidiRemote : this.peerStreamMaxDataBidiLocal) : (locallyInitiated ? this.peerStreamMaxDataUni : 0);
        long streamMaxData = locallyInitiated ? sendLimit : receiveLimit;
        return new QuicStreamState(streamId, streamMaxData, sendLimit, receiveLimit);
    }
}
