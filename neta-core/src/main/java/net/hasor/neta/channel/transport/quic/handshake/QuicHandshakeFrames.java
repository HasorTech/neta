/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.handshake;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicException;
import net.hasor.neta.channel.transport.quic.QuicFrameType;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;
import net.hasor.neta.channel.transport.quic.frame.QuicFrameException;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicAckFrames;

/** Validates frames carried in Initial and Handshake packets in wire order. */
public final class QuicHandshakeFrames {
    private QuicHandshakeFrames() {
    }

    @FunctionalInterface
    public interface AckHandler {
        void receive(QuicAckFrame frame) throws QuicException;
    }

    public static boolean read(byte[] payload, boolean protectedHandshake, AckHandler ackHandler, Runnable peerClosed) throws QuicException {
        if (payload.length == 0 && protectedHandshake) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "QUIC packet contains no frames");
        }
        boolean eliciting = false;
        int pos = 0;

        while (pos < payload.length) {
            if (payload[pos] == QuicFrameType.PADDING) {
                do {
                    pos++;
                } while (pos < payload.length && payload[pos] == QuicFrameType.PADDING);
                continue;
            }
            long ft = 0;
            try {
                long[] typeResult = QuicVarInt.decode(payload, pos);
                ft = typeResult[0];
                if (typeResult[1] != QuicVarInt.encodedLength(ft)) {
                    throw new QuicFrameException(ft, QuicErrorCode.PROTOCOL_VIOLATION, "Frame type must use the shortest encoding", null);
                }

                pos += (int) typeResult[1];
                if (ft == QuicFrameType.PADDING || ft == QuicFrameType.PING) {
                    eliciting |= ft == QuicFrameType.PING;
                    continue;
                } else if (ft == QuicFrameType.ACK || ft == QuicFrameType.ACK_ECN) {
                    try {
                        QuicAckFrame ack = QuicAckFrames.decode(payload, pos, ft == QuicFrameType.ACK_ECN);
                        ackHandler.receive(ack);
                        pos = ack.getEnd();
                    } catch (QuicException e) {
                        throw new QuicFrameException(ft, e.getErrorCode(), e.getMessage(), e);
                    } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
                        throw new QuicFrameException(ft, QuicErrorCode.FRAME_ENCODING_ERROR, "Malformed Initial/Handshake ACK frame", e);
                    }
                } else if (ft == QuicFrameType.CRYPTO) {
                    eliciting = true;
                    long[] tmp = QuicVarInt.decode(payload, pos);
                    pos += (int) tmp[1]; // CRYPTO offset
                    tmp = QuicVarInt.decode(payload, pos);
                    pos += (int) tmp[1];
                    if (tmp[0] > payload.length - pos) {
                        throw new IllegalArgumentException("Truncated CRYPTO frame");
                    }

                    pos += (int) tmp[0];
                } else if (ft == QuicFrameType.CONNECTION_CLOSE) {
                    long[] tmp = QuicVarInt.decode(payload, pos);
                    long closeErrorCode = tmp[0];
                    pos += (int) tmp[1];
                    tmp = QuicVarInt.decode(payload, pos);
                    pos += (int) tmp[1]; // triggering frame type
                    tmp = QuicVarInt.decode(payload, pos);
                    long reasonLen = tmp[0];
                    pos += (int) tmp[1];
                    if (reasonLen > payload.length - pos) {
                        throw new IllegalArgumentException("Truncated CONNECTION_CLOSE reason");
                    }

                    peerClosed.run();
                    String name = closeErrorCode >= 0x100 && closeErrorCode <= 0x1ff ? tlsAlertName(closeErrorCode - 0x100) : quicTransportErrorName(closeErrorCode);
                    throw new QuicException(closeErrorCode, "Peer closed QUIC handshake: " + name + " (0x" + Long.toHexString(closeErrorCode) + ")");
                } else {
                    boolean known = ft <= QuicFrameType.HANDSHAKE_DONE || ft == QuicFrameType.DATAGRAM || ft == QuicFrameType.DATAGRAM_LEN;
                    throw new QuicFrameException(ft, known ? QuicErrorCode.PROTOCOL_VIOLATION : QuicErrorCode.FRAME_ENCODING_ERROR, "Invalid frame type in Initial/Handshake: " + ft, null);
                }
            } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
                throw new QuicFrameException(ft, QuicErrorCode.FRAME_ENCODING_ERROR, "Malformed Initial/Handshake frame", e);
            }
        }

        return eliciting;
    }

    /**
     * Returns a human-readable name for common QUIC transport error codes.
     */
    private static String quicTransportErrorName(long code) {
        switch ((int) code) {
            case 0x00:
                return "NO_ERROR";
            case 0x01:
                return "INTERNAL_ERROR";
            case 0x02:
                return "CONNECTION_REFUSED";
            case 0x03:
                return "FLOW_CONTROL_ERROR";
            case 0x04:
                return "STREAM_LIMIT_ERROR";
            case 0x05:
                return "STREAM_STATE_ERROR";
            case 0x06:
                return "FINAL_SIZE_ERROR";
            case 0x07:
                return "FRAME_ENCODING_ERROR";
            case 0x08:
                return "TRANSPORT_PARAMETER_ERROR";
            case 0x09:
                return "CONNECTION_ID_LIMIT_ERROR";
            case 0x0a:
                return "PROTOCOL_VIOLATION";
            case 0x0b:
                return "INVALID_TOKEN";
            case 0x0c:
                return "APPLICATION_ERROR";
            case 0x0d:
                return "CRYPTO_BUFFER_EXCEEDED";
            case 0x0e:
                return "KEY_UPDATE_ERROR";
            case 0x0f:
                return "AEAD_LIMIT_REACHED";
            case 0x10:
                return "NO_VIABLE_PATH";
            default:
                return "unknown(0x" + Long.toHexString(code) + ")";
        }
    }

    private static String tlsAlertName(long code) {
        switch ((int) code) {
            case 42:
                return "bad_certificate";
            case 44:
                return "certificate_revoked";
            case 45:
                return "certificate_expired";
            case 46:
                return "certificate_unknown";
            case 47:
                return "illegal_parameter";
            case 48:
                return "unknown_ca";
            case 20:
                return "bad_record_mac";
            case 21:
                return "decryption_failed";
            case 22:
                return "record_overflow";
            case 40:
                return "handshake_failure";
            case 70:
                return "protocol_version";
            case 71:
                return "insufficient_security";
            case 80:
                return "internal_error";
            case 86:
                return "inappropriate_fallback";
            case 90:
                return "user_canceled";
            case 109:
                return "missing_extension";
            case 110:
                return "unsupported_extension";
            case 112:
                return "unrecognized_name";
            case 116:
                return "certificate_required";
            case 120:
                return "no_application_protocol";
            default:
                return "unknown (" + code + ")";
        }
    }
}
