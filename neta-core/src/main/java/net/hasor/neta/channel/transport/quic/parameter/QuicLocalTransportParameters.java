/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.parameter;
import java.io.ByteArrayOutputStream;
import net.hasor.cobble.ArrayUtils;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import static net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterIds.*;

/** Configured transport parameters shared by one handshake and its connection. */
public final class QuicLocalTransportParameters {
    public static final int ACTIVE_CONNECTION_ID_LIMIT = 8;

    private final QuicVersion preferredVersion;
    private final long        idleTimeout;
    private final int         maxUdpPayloadSize;
    private final long        maxData;
    private final long        bidiLocalData;
    private final long        bidiRemoteData;
    private final long        uniData;
    private final long        bidiStreams;
    private final long        uniStreams;
    private final long        datagramFrameSize;

    public QuicLocalTransportParameters(QuicSoConfig config, int maxUdpPayloadSize) {
        this.preferredVersion = config.getQuicVersion();
        this.idleTimeout = config.getTpMaxIdleTimeout();
        this.maxUdpPayloadSize = maxUdpPayloadSize;
        this.maxData = config.getTpInitialFrameMaxData();
        this.bidiLocalData = config.getTpInitialMaxStreamDataBidiLocal();
        this.bidiRemoteData = config.getTpInitialMaxStreamDataBidiRemote();
        this.uniData = config.getTpInitialMaxStreamDataUni();
        this.bidiStreams = config.getTpInitialMaxStreamsBidi();
        this.uniStreams = config.getTpInitialMaxStreamsUni();
        this.datagramFrameSize = config.isDisableDatagram() ? 0 : config.getTpInitialDatagramFrameMaxData();
    }

    public byte[] encode(QuicVersion version, boolean clientMode, boolean offerCompatibleVersion, byte[] sourceConnectionId, byte[] originalDestinationCid, byte[] retrySourceConnectionId) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(256);
        writeTransportParamBytes(out, QuicVersionInformation.PARAMETER, QuicVersionInformation.encode(version.getVersion(), clientMode, offerCompatibleVersion));
        // CID parameters required by RFC 9000 §7.3, whose values are byte arrays rather than VarInt.
        // original_destination_connection_id (0x00): the server must carry it.
        if (!clientMode && ArrayUtils.isNotEmpty(originalDestinationCid)) {
            writeTransportParamBytes(out, PARAM_ORIGINAL_DESTINATION_CID, originalDestinationCid);
        }
        // initial_source_connection_id (0x0f): both peers must carry it.
        if (sourceConnectionId != null) {
            writeTransportParamBytes(out, PARAM_INITIAL_SOURCE_CID, sourceConnectionId);
        }
        if (!clientMode && retrySourceConnectionId != null) {
            writeTransportParamBytes(out, PARAM_RETRY_SOURCE_CID, retrySourceConnectionId);
        }
        // Standard VarInt transport parameters.
        writeTransportParam(out, PARAM_MAX_IDLE_TIMEOUT, this.idleTimeout);
        writeTransportParam(out, PARAM_MAX_UDP_PAYLOAD_SIZE, this.maxUdpPayloadSize);
        writeTransportParam(out, PARAM_INITIAL_MAX_DATA, this.maxData);
        writeTransportParam(out, PARAM_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL, this.bidiLocalData);
        writeTransportParam(out, PARAM_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE, this.bidiRemoteData);
        writeTransportParam(out, PARAM_INITIAL_MAX_STREAM_DATA_UNI, this.uniData);
        writeTransportParam(out, PARAM_INITIAL_MAX_STREAMS_BIDI, this.bidiStreams);
        writeTransportParam(out, PARAM_INITIAL_MAX_STREAMS_UNI, this.uniStreams);
        writeTransportParam(out, PARAM_ACTIVE_CONNECTION_ID_LIMIT, ACTIVE_CONNECTION_ID_LIMIT);
        if (this.datagramFrameSize > 0) {
            writeTransportParam(out, PARAM_MAX_DATAGRAM_FRAME_SIZE, this.datagramFrameSize);
        }
        return out.toByteArray();
    }

    private static void writeTransportParam(ByteArrayOutputStream out, int paramId, long value) {
        writeTransportParamBytes(out, paramId, QuicVarInt.encode(value));
    }

    /**
     * Writes a byte-array transport parameter in QUIC encoding format, for example Connection ID;
     * format: paramId(VarInt)|length(VarInt)|value.
     */
    private static void writeTransportParamBytes(ByteArrayOutputStream out, int paramId, byte[] value) {
        out.writeBytes(QuicVarInt.encode(paramId));
        out.writeBytes(QuicVarInt.encode(value.length));
        out.writeBytes(value);
    }

    public QuicVersion getPreferredVersion() {
        return this.preferredVersion;
    }

    public long getIdleTimeout() {
        return this.idleTimeout;
    }

    public long getMaxData() {
        return this.maxData;
    }

    public long getBidiLocalData() {
        return this.bidiLocalData;
    }

    public long getBidiRemoteData() {
        return this.bidiRemoteData;
    }

    public long getUniData() {
        return this.uniData;
    }

    public long getBidiStreams() {
        return this.bidiStreams;
    }

    public long getUniStreams() {
        return this.uniStreams;
    }

    public long getDatagramFrameSize() {
        return this.datagramFrameSize;
    }
}
