/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.net.*;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;
import net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterReader;
import static net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterIds.*;

/** Decodes the peer's transport parameters, keeps their negotiated values and retains the first validation failure. */
final class QuicPeerTransportParameters {
    // Peer Transport Parameters (RFC 9000 §18.2) — validated receive-side values.
    /**
     * Non-zero when the peer's transport parameters violated a MUST-level RFC 9000 §7.3 / §18.2
     * constraint; carries the QUIC error code (typically {@code TRANSPORT_PARAMETER_ERROR=0x08})
     * that callers should use when closing the connection.
     */
    private long    peerTransportParamError;
    /** Human-readable reason accompanying {@link #peerTransportParamError}; never null when the error is non-zero. */
    private String  peerTransportParamErrorReason;
    private boolean havePeerAckParameters;
    /** Peer-advertised {@code ack_delay_exponent} (RFC 9000 §18.2), defaulting to 3 when omitted. */
    private int     peerAckDelayExponent        = 3;
    /** Peer-advertised {@code max_ack_delay} in ms (RFC 9000 §18.2), defaulting to 25 when omitted. */
    private long    peerMaxAckDelay             = 25L;
    /** Peer-advertised {@code active_connection_id_limit} (RFC 9000 §18.2), defaulting to 2 when omitted. */
    private long    peerActiveConnectionIdLimit = 2L;
    /** Whether the peer sent {@code disable_active_migration} (RFC 9000 §18.2); when true, active migration is forbidden. */
    private boolean peerDisableActiveMigration;
    /** Peer-advertised {@code stateless_reset_token} (server only; 16 bytes), or null when absent. */
    private byte[]  peerStatelessResetToken;

    QuicInitConfigData read(SocketAddress remoteAddr, byte[] peerParams, boolean clientMode, QuicSoConfig soConfig, byte[] expectedOriginalDcid, byte[] expectedScid, boolean retryProcessed, byte[] retrySourceCid) {
        QuicInitConfigData data = new QuicInitConfigData();
        if (peerParams != null) {
            // Raw CID-valued transport parameters, validated below per RFC 9000 §7.3.
            byte[] tpOriginalDcid = null;
            byte[] tpInitialScid = null;
            byte[] tpRetryScid = null;

            QuicTransportParameterReader reader = new QuicTransportParameterReader(peerParams, clientMode);
            while (reader.hasNext()) {
                try {
                    reader.next();
                } catch (IllegalArgumentException invalid) {
                    markTpError(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, invalid.getMessage());
                    return data;
                }
                int valueStart = reader.getValueStart();
                int paramLen = reader.getValueLength();
                long paramValue = reader.getIntegerValue();
                switch (reader.getType()) {
                    case PARAM_MAX_UDP_PAYLOAD_SIZE:
                        data.setPeerMaxUdpPayloadSize(paramValue);
                        break;
                    case PARAM_MAX_IDLE_TIMEOUT:
                        data.setPeerMaxIdleTimeout(paramValue);
                        break;
                    case PARAM_INITIAL_MAX_DATA:
                        data.setPeerMaxData(paramValue);
                        break;
                    case PARAM_INITIAL_MAX_STREAMS_BIDI:
                        data.setPeerMaxStreamsBidi(paramValue);
                        break;
                    case PARAM_INITIAL_MAX_STREAMS_UNI:
                        data.setPeerMaxStreamsUni(paramValue);
                        break;
                    case PARAM_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL:
                        // The peer's bidi local value limits our send quota on peer-initiated bidirectional streams.
                        data.setPeerStreamMaxDataBidiLocal(paramValue);
                        break;
                    case PARAM_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE:
                        // The peer's bidi remote value limits our send quota on locally initiated bidirectional streams.
                        data.setPeerStreamMaxDataBidiRemote(paramValue);
                        break;
                    case PARAM_INITIAL_MAX_STREAM_DATA_UNI:
                        data.setPeerStreamMaxDataUni(paramValue);
                        break;
                    case PARAM_MAX_DATAGRAM_FRAME_SIZE:
                        data.setDatagramMaxDataSize(paramValue);
                        break;
                    case PARAM_ACK_DELAY_EXPONENT:
                        this.peerAckDelayExponent = (int) paramValue;
                        break;
                    case PARAM_MAX_ACK_DELAY:
                        this.peerMaxAckDelay = paramValue;
                        break;
                    case PARAM_ACTIVE_CONNECTION_ID_LIMIT:
                        this.peerActiveConnectionIdLimit = paramValue;
                        break;
                    case PARAM_DISABLE_ACTIVE_MIGRATION:
                        // RFC 9000 §18.2: zero-length flag parameter.
                        this.peerDisableActiveMigration = true;
                        break;
                    case PARAM_PREFERRED_ADDRESS:
                        int cidLength = peerParams[valueStart + 24] & 255;
                        data.preferredAddress = preferredEndpoint(peerParams, valueStart, remoteAddr);
                        data.preferredConnectionId = slice(peerParams, valueStart + 25, cidLength);
                        data.preferredResetToken = slice(peerParams, valueStart + 25 + cidLength, 16);
                        if (Arrays.equals(data.preferredConnectionId, expectedScid)) {
                            markTpError(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, "preferred_address reuses initial connection ID");
                        }
                        break;
                    case PARAM_STATELESS_RESET_TOKEN:
                        this.peerStatelessResetToken = slice(peerParams, valueStart, paramLen);
                        break;
                    case PARAM_ORIGINAL_DESTINATION_CID:
                        tpOriginalDcid = slice(peerParams, valueStart, paramLen);
                        break;
                    case PARAM_INITIAL_SOURCE_CID:
                        tpInitialScid = slice(peerParams, valueStart, paramLen);
                        break;
                    case PARAM_RETRY_SOURCE_CID:
                        tpRetryScid = slice(peerParams, valueStart, paramLen);
                        break;
                    default:
                        // Unknown or currently unsupported transport parameters are skipped directly.
                        break;
                }
            }

            // ── RFC 9000 §7.3 CID transport parameter receive-side validation ─────────
            if (this.peerTransportParamError == 0) {
                validatePeerCidParams(tpOriginalDcid, tpInitialScid, tpRetryScid, expectedOriginalDcid, expectedScid, clientMode, retryProcessed, retrySourceCid);
            }
            this.havePeerAckParameters = this.peerTransportParamError == 0;
            return data;
        }

        // Fall back to local soConfig defaults if no peer transport parameters were obtained.
        data.setPeerMaxData(soConfig.getTpInitialFrameMaxData());
        data.setPeerMaxStreamsBidi(soConfig.getTpInitialMaxStreamsBidi());
        data.setPeerMaxStreamsUni(soConfig.getTpInitialMaxStreamsUni());
        data.setPeerStreamMaxDataBidiLocal(soConfig.getTpInitialMaxStreamDataBidiLocal());
        data.setPeerStreamMaxDataBidiRemote(soConfig.getTpInitialMaxStreamDataBidiRemote());
        data.setPeerStreamMaxDataUni(soConfig.getTpInitialMaxStreamDataUni());
        data.setDatagramMaxDataSize(soConfig.getTpInitialDatagramFrameMaxData());
        return data;
    }

    /**
     * Performs RFC 9000 §7.3 receive-side CID validation and, on violation, records the QUIC
     * error code into {@link #peerTransportParamError}.
     * <p>
     * Rules enforced (excerpt):
     * <ul>
     *   <li>Server MUST send {@code original_destination_connection_id}; client MUST check it
     *       against the DCID carried in its first Initial.</li>
     *   <li>Both peers MUST send {@code initial_source_connection_id}; the receiver MUST match it
     *       against the SCID the peer used in its first Initial.</li>
     *   <li>If a Retry was processed by the client, the server MUST send {@code retry_source_connection_id}
     *       equal to the SCID carried in the Retry, and MUST NOT send it otherwise.</li>
     * </ul>
     */
    private void validatePeerCidParams(byte[] tpOdcid, byte[] tpIscid, byte[] tpRscid, byte[] expectedOriginalDcid, byte[] expectedScid, boolean clientMode, boolean retryProcessed, byte[] retrySourceCid) {
        // initial_source_connection_id is mandatory for both peers.
        if (tpIscid == null) {
            markTpError(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, "missing initial_source_connection_id (RFC 9000 §7.3)");
            return;
        }
        if (!bytesEqual(tpIscid, expectedScid)) {
            markTpError(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, "initial_source_connection_id mismatch (RFC 9000 §7.3)");
            return;
        }

        if (clientMode) {
            // Client expectations on server's transport parameters.
            if (tpOdcid == null) {
                markTpError(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, "server missing original_destination_connection_id (RFC 9000 §7.3)");
                return;
            }
            if (!bytesEqual(tpOdcid, expectedOriginalDcid)) {
                markTpError(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, "original_destination_connection_id mismatch (RFC 9000 §7.3)");
                return;
            }

            if (retryProcessed) {
                if (tpRscid == null) {
                    markTpError(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, "server missing retry_source_connection_id after Retry (RFC 9000 §7.3)");
                    return;
                }
                if (!bytesEqual(tpRscid, retrySourceCid)) {
                    markTpError(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, "retry_source_connection_id mismatch (RFC 9000 §7.3)");
                }
            } else if (tpRscid != null) {
                markTpError(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, "retry_source_connection_id sent without Retry (RFC 9000 §7.3)");
            }
        }
    }

    /** Sets {@link #peerTransportParamError} only when no prior error has been recorded. */
    private void markTpError(long code, String reason) {
        if (this.peerTransportParamError == 0) {
            this.peerTransportParamError = code;
            this.peerTransportParamErrorReason = reason;
        }
    }

    /** Copies {@code length} bytes from {@code src[offset..offset+length)}; returns an empty array when {@code length == 0}. */
    private static byte[] slice(byte[] src, int offset, int length) {
        byte[] out = new byte[length];
        if (length > 0) {
            System.arraycopy(src, offset, out, 0, length);
        }
        return out;
    }

    /** Byte-array equality tolerating null as "absent" (two nulls are equal). */
    private static boolean bytesEqual(byte[] a, byte[] b) {
        return Arrays.equals(a == null ? new byte[0] : a, b == null ? new byte[0] : b);
    }

    /**
     * Returns the QUIC error code recorded during peer transport-parameter validation, or
     * {@code 0} when no violation was detected. Callers should invoke this after
     * {@link #read} and close the connection with the returned code when non-zero.
     */
    long getPeerTransportParamError() {
        return this.peerTransportParamError;
    }

    /** Returns a human-readable reason for the transport-parameter violation; never null when the error is non-zero. */
    String getPeerTransportParamErrorReason() {
        return this.peerTransportParamErrorReason;
    }

    long peerAckDelayMicros(QuicAckFrame ack, boolean established) {
        if (!this.havePeerAckParameters) {
            return 0;
        }
        long delay = ack.delayMicros(this.peerAckDelayExponent);
        return established ? Math.min(delay, this.peerMaxAckDelay * 1000) : delay;
    }

    /** Returns the peer-advertised {@code ack_delay_exponent} (RFC 9000 §18.2), 3 when omitted. */
    int getPeerAckDelayExponent() {
        return this.peerAckDelayExponent;
    }

    /** Returns the peer-advertised {@code max_ack_delay} in milliseconds (RFC 9000 §18.2), 25 when omitted. */
    long getPeerMaxAckDelay() {
        return this.peerMaxAckDelay;
    }

    /** Returns the peer-advertised {@code active_connection_id_limit} (RFC 9000 §18.2), 2 when omitted. */
    long getPeerActiveConnectionIdLimit() {
        return this.peerActiveConnectionIdLimit;
    }

    /** Returns {@code true} when the peer sent {@code disable_active_migration} (RFC 9000 §18.2). */
    boolean isPeerDisableActiveMigration() {
        return this.peerDisableActiveMigration;
    }

    /** Returns the peer-advertised {@code stateless_reset_token} (server only), or null when absent. */
    byte[] getPeerStatelessResetToken() {
        return this.peerStatelessResetToken;
    }

    static InetSocketAddress preferredEndpoint(byte[] parameters, int offset, SocketAddress remote) {
        boolean ipv6 = remote instanceof InetSocketAddress peer && peer.getAddress() instanceof Inet6Address;
        InetSocketAddress preferred = readEndpoint(parameters, offset, ipv6);
        return preferred != null ? preferred : readEndpoint(parameters, offset, !ipv6);
    }

    private static InetSocketAddress readEndpoint(byte[] parameters, int offset, boolean ipv6) {
        int start = ipv6 ? offset + 6 : offset;
        int end = start + (ipv6 ? 16 : 4);
        int port = (parameters[end] & 255) << 8 | (parameters[end + 1] & 255);
        try {
            InetAddress address = InetAddress.getByAddress(Arrays.copyOfRange(parameters, start, end));
            return port == 0 || address.isAnyLocalAddress() ? null : new InetSocketAddress(address, port);
        } catch (UnknownHostException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

}
