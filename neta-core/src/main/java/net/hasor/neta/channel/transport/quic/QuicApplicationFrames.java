/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicAckFrames;
import net.hasor.neta.channel.transport.quic.handshake.QuicPostHandshakeCrypto;

/** Dispatches application-space frames, enforcing packet-level legality, progress and ACK semantics. */
final class QuicApplicationFrames {
    private static final Logger                  logger           = Logger.getLogger(QuicApplicationFrames.class);
    private final        QuicChannelAsync        connection;
    private final        QuicBlockedWriters      writers;
    private final        QuicApplicationRecovery recovery;
    private final        QuicDatagramEndpoint    datagrams;
    private final        QuicStreamLimits        streamLimits;
    private final        QuicPostHandshakeCrypto postHandshakeCrypto;
    private final        QuicPathFrameReceiver   pathFrames;
    private final        QuicNoProgressBudget    noProgressBudget = new QuicNoProgressBudget();

    QuicApplicationFrames(QuicChannelAsync connection, QuicApplicationRecovery recovery, QuicBlockedWriters writers, QuicDatagramEndpoint datagrams, QuicStreamLimits streamLimits, QuicPostHandshakeCrypto crypto, QuicPathFrameReceiver pathFrames) {
        this.connection = connection;
        this.writers = writers;
        this.recovery = recovery;
        this.datagrams = datagrams;
        this.streamLimits = streamLimits;
        this.postHandshakeCrypto = crypto;
        this.pathFrames = pathFrames;
    }

    void receive(long packetNumber, byte[] payload, byte[] destinationCid, QuicPeerPath path, long receivedAt, boolean early) {
        Packet packet = new Packet(payload);
        try {
            while (packet.pos < payload.length) {
                if (payload[packet.pos] == QuicFrameType.PADDING) {
                    do {
                        packet.pos++;
                    } while (packet.pos < payload.length && payload[packet.pos] == QuicFrameType.PADDING);
                    continue;
                }
                packet.type = 0; // A truncated type has no triggering frame.
                int start = packet.pos;
                packet.type = packet.read();
                if (connection.getHandshake().isSslEnabled() && packet.pos - start != QuicVarInt.encodedLength(packet.type)) {
                    throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Frame type must use the shortest encoding");
                }
                int type = packet.type > Integer.MAX_VALUE ? -1 : (int) packet.type;
                if (early && forbiddenInEarlyData(type)) {
                    throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Frame forbidden in 0-RTT");
                }
                if (!dispatch(type, start, packet, early, receivedAt, destinationCid, path)) {
                    return;
                }
            }
        } catch (QuicVarInt.Truncated truncated) {
            connection.closeWithError(QuicErrorCode.FRAME_ENCODING_ERROR, packet.type, truncated.getMessage(), null);
            return;
        } catch (QuicException failure) {
            connection.closeWithError(failure.getErrorCode(), packet.type, failure.getMessage(), null);
            return;
        }
        if (connection.getHandshake().isSslEnabled() && this.noProgressBudget.observe(packet.noProgress, packet.progress)) {
            connection.closeWithError(QuicErrorCode.INTERNAL_ERROR, "Excessive nonproductive QUIC control frames", null);
            return;
        }
        connection.finishReceivedPacket(packetNumber, packet.ackEliciting, receivedAt);
    }

    private boolean dispatch(int type, int start, Packet packet, boolean early, long receivedAt, byte[] destinationCid, QuicPeerPath path) throws QuicException {
        switch (type) {
            case QuicFrameType.ACK:
            case QuicFrameType.ACK_ECN:
                QuicAckFrame ack;
                try {
                    ack = QuicAckFrames.decode(packet.payload, packet.pos, type == QuicFrameType.ACK_ECN);
                } catch (IllegalArgumentException e) {
                    throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, e.getMessage(), e);
                }
                packet.pos = ack.getEnd();
                packet.countProgress(this.recovery.receiveApplicationAck(ack, path, receivedAt));
                return true;
            case QuicFrameType.PADDING:
                packet.progress++;
                return true;
            case QuicFrameType.CONNECTION_CLOSE:
            case QuicFrameType.CONNECTION_CLOSE_APP:
                receiveClose(packet, type);
                return false;
        }

        packet.ackEliciting = true;
        switch (type) {
            case QuicFrameType.MAX_DATA:
                packet.countProgress(writers.receiveMaxData(packet.read()));
                return true;
            case QuicFrameType.MAX_STREAM_DATA:
                long id = packet.read();
                long limit = packet.read();
                boolean known = connection.streamState(id) != null;
                if (connection.getHandshake().isSslEnabled() && !connection.acceptStreamCreditControl(id, type)) {
                    return false;
                }
                packet.countProgress(writers.raiseStreamCredit(id, limit, known));
                return true;
            case QuicFrameType.MAX_STREAMS_BIDI:
            case QuicFrameType.MAX_STREAMS_UNI:
                long count = packet.read();
                if (count > QuicChannelAsync.MAX_STREAM_COUNT) {
                    throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "MAX_STREAMS exceeds the stream ID space");
                }
                synchronized (connection) {
                    packet.countProgress(this.streamLimits.raisePeerCount(type == QuicFrameType.MAX_STREAMS_BIDI, count));
                }
                return true;
        }

        packet.progress++;
        switch (type) {
            case QuicFrameType.PING:
                return true;
            case QuicFrameType.HANDSHAKE_DONE:
                if (connection.isClientMode()) {
                    connection.getHandshake().processHandshakeDone();
                } else if (connection.getHandshake().isSslEnabled()) {
                    throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Client sent HANDSHAKE_DONE");
                }
                return true;
            case QuicFrameType.RESET_STREAM:
                long resetStreamId = packet.read();
                long resetCode = packet.read();
                long finalSize = packet.read();
                return connection.receiveResetStream(resetStreamId, resetCode, finalSize);
            case QuicFrameType.STOP_SENDING:
                long stoppedStreamId = packet.read();
                long stopCode = packet.read();
                return connection.receiveStopSending(stoppedStreamId, stopCode);
            case QuicFrameType.CRYPTO:
                return receiveCrypto(packet);
            case QuicFrameType.DATA_BLOCKED:
                packet.pos = dataBlocked(packet.payload, packet.pos, type);
                return true;
            case QuicFrameType.STREAM_DATA_BLOCKED:
                packet.pos = streamDataBlocked(packet.payload, packet.pos, type);
                return packet.pos >= 0;
            case QuicFrameType.STREAMS_BLOCKED_BIDI:
            case QuicFrameType.STREAMS_BLOCKED_UNI:
                packet.pos = streamsBlocked(packet.payload, packet.pos, type);
                return packet.pos >= 0;
        }

        if (QuicFrameType.isStream(type)) {
            packet.pos = connection.handleStreamFrame(packet.payload, packet.pos, type, early);
            return packet.pos >= 0;
        }
        if (QuicFrameType.isDatagram(type)) {
            packet.pos = this.datagrams.receive(connection.applicationChannel(), packet.payload, packet.pos, type, start, early);
            return true;
        }
        int next = this.pathFrames.receiveIfPresent(type, packet.payload, packet.pos, destinationCid, path);
        if (next >= 0) {
            packet.pos = next;
            return true;
        }
        String msg = "Unknown QUIC frame type 0x" + Long.toHexString(packet.type) + " at offset " + start;
        logger.error(msg);
        if (!connection.getHandshake().isSslEnabled()) {
            connection.notifyAllChannelsException(new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, msg));
        }
        throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, msg);
    }

    private static boolean forbiddenInEarlyData(int type) {
        return type == QuicFrameType.ACK || type == QuicFrameType.ACK_ECN || type == QuicFrameType.CRYPTO || type == QuicFrameType.HANDSHAKE_DONE || type == QuicFrameType.NEW_TOKEN || type == QuicFrameType.PATH_RESPONSE || type == QuicFrameType.RETIRE_CONNECTION_ID;
    }

    private boolean receiveCrypto(Packet packet) throws QuicException {
        try {
            long offset = packet.read();
            long length = packet.read();
            if (length > packet.payload.length - packet.pos) {
                throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Truncated CRYPTO data");
            }
            if (!this.postHandshakeCrypto.receive(offset, packet.payload, packet.pos, (int) length, connection.getHandshake()::acceptNewSessionTicket)) {
                return false;
            }
            packet.pos += (int) length;
            return !connection.isClosed();
        } catch (IllegalArgumentException truncated) {
            throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Truncated CRYPTO frame header", truncated);
        }
    }

    private void receiveClose(Packet packet, int type) throws QuicException {
        long code = packet.read();
        if (type == QuicFrameType.CONNECTION_CLOSE) {
            packet.read(); // Triggering frame type.
        }
        long length = packet.read();
        if (length > packet.payload.length - packet.pos) {
            throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Truncated CONNECTION_CLOSE reason");
        }
        String reason = new String(packet.payload, packet.pos, (int) length, java.nio.charset.StandardCharsets.UTF_8);
        if (connection.getContext().getConfig().isPrintLog()) {
            logger.info("[QUIC] CONNECTION_CLOSE errorCode=" + code + " reason=" + reason);
        }
        connection.enterDraining(new QuicConnectionCloseException(code, reason));
    }

    private static final class Packet {
        final byte[] payload;
        int     pos;
        long    type;
        int     progress;
        int     noProgress;
        boolean ackEliciting;

        Packet(byte[] payload) {
            this.payload = payload;
        }

        long read() {
            long[] value = QuicVarInt.decode(this.payload, this.pos);
            this.pos += (int) value[1];
            return value[0];
        }

        void countProgress(boolean increased) {
            if (increased) {
                this.progress++;
            } else {
                this.noProgress++;
            }
        }
    }

    private int dataBlocked(byte[] payload, int pos, int frameType) {
        long[] tmp = QuicVarInt.decode(payload, pos);
        long maximumData = tmp[0];
        pos += (int) tmp[1];
        if (connection.getContext().getConfig().isPrintLog()) {
            logger.info("[QUIC] DATA_BLOCKED at " + maximumData + " bytes");
        }
        if (connection.getHandshake().isSslEnabled()) {
            return pos;
        }
        // Auto-expand flow control window and send MAX_DATA
        long newMaxData = connection.getFlowControl().shouldExpandConnectionWindow();
        if (newMaxData < 0) {
            // Force expand since peer is blocked
            newMaxData = Math.max(maximumData * 2, connection.getFlowControl().getConnectionMaxData() * 2);
            connection.getFlowControl().updateConnectionMaxData(newMaxData);
        }
        byte[] maxDataFrame = QuicFlowControl.buildMaxDataFrame(newMaxData);
        connection.sendControlFrame(maxDataFrame, null);
        return pos;
    }

    private int streamDataBlocked(byte[] payload, int pos, int frameType) {
        long[] sidResult = QuicVarInt.decode(payload, pos);
        long streamId = sidResult[0];
        pos += (int) sidResult[1];
        long[] maxResult = QuicVarInt.decode(payload, pos);
        long maximumStreamData = maxResult[0];
        pos += (int) maxResult[1];
        if (connection.getContext().getConfig().isPrintLog()) {
            logger.info("[QUIC] STREAM_DATA_BLOCKED stream=" + streamId + " at " + maximumStreamData + " bytes");
        }
        if (connection.getHandshake().isSslEnabled()) {
            if (!connection.acceptStreamCreditControl(streamId, frameType)) {
                return -1;
            }
            return pos;
        }
        QuicStreamChannel stream = connection.findStream(streamId);
        if (stream != null) {
            // Auto-expand stream flow control
            long newMax = Math.max(maximumStreamData * 2, stream.getMaxDataSize() * 2);
            byte[] maxStreamDataFrame = QuicFlowControl.buildMaxStreamDataFrame(streamId, newMax);
            connection.sendControlFrame(maxStreamDataFrame, null);
            stream.updateMaxDataSize(newMax);
        } else {
            QuicStreamState state = connection.streamState(streamId);
            if (state != null) {
                long newMax = Math.max(maximumStreamData * 2, state.getMaxDataSize() * 2);
                byte[] maxStreamDataFrame = QuicFlowControl.buildMaxStreamDataFrame(streamId, newMax);
                connection.sendControlFrame(maxStreamDataFrame, null);
                state.updateMaxDataSize(newMax);
            }
        }
        return pos;
    }

    private int streamsBlocked(byte[] payload, int pos, int frameType) {
        long[] tmp = QuicVarInt.decode(payload, pos);
        long maximumStreams = tmp[0];
        pos += (int) tmp[1];
        boolean bidi = (frameType == QuicFrameType.STREAMS_BLOCKED_BIDI);
        if (connection.getContext().getConfig().isPrintLog()) {
            logger.info("[QUIC] STREAMS_BLOCKED " + (bidi ? "bidi" : "uni") + " at " + maximumStreams);
        }
        if (connection.getHandshake().isSslEnabled()) {
            if (maximumStreams > QuicChannelAsync.MAX_STREAM_COUNT) {
                connection.closeWithError(QuicErrorCode.FRAME_ENCODING_ERROR, frameType, "STREAMS_BLOCKED exceeds the stream ID space", null);
                return -1;
            }
            return pos;
        }
        // Notify the connection-level channel so the application can decide to increase limits
        if (connection.applicationChannel() != null) {
            // Auto-expand: increase by 10 more streams
            long currentMax = bidi ? connection.getSoConfig().getTpInitialMaxStreamsBidi() : connection.getSoConfig().getTpInitialMaxStreamsUni();
            long newMax = Math.max(maximumStreams + 10, currentMax + 10);
            int maxFrameType = bidi ? QuicFrameType.MAX_STREAMS_BIDI : QuicFrameType.MAX_STREAMS_UNI;
            byte[] typeBytes = QuicVarInt.encode(maxFrameType);
            byte[] valBytes = QuicVarInt.encode(newMax);
            byte[] frame = new byte[typeBytes.length + valBytes.length];
            System.arraycopy(typeBytes, 0, frame, 0, typeBytes.length);
            System.arraycopy(valBytes, 0, frame, typeBytes.length, valBytes.length);
            connection.sendControlFrame(frame, null);
        }
        return pos;
    }
}
