/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.parameter;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import static net.hasor.neta.channel.transport.quic.parameter.QuicTransportParameterIds.*;

/** Reads RFC 9000 transport parameters within a single TLS extension. */
public final class QuicTransportParameterReader {
    private final byte[]    bytes;
    private final boolean   readingServerParameters;
    private       boolean   emptyInitialCid;
    private final Set<Long> seen = new HashSet<>();
    private       int       position;
    private       int       type;
    private       int       valueStart;
    private       int       valueLength;
    private       long      integerValue;

    public QuicTransportParameterReader(byte[] bytes, boolean readingServerParameters) {
        this.readingServerParameters = readingServerParameters;
        this.bytes = bytes;
    }

    public boolean hasNext() {
        return this.position < this.bytes.length;
    }

    public void next() {
        long id = readInteger();
        long length = readInteger();
        if (length > this.bytes.length - this.position) {
            throw new IllegalArgumentException("Truncated transport parameter " + id);
        }
        if (!this.seen.add(id)) {
            throw new IllegalArgumentException("Duplicate transport parameter " + id);
        }

        this.type = id <= Integer.MAX_VALUE ? (int) id : -1;
        this.valueStart = this.position;
        this.valueLength = (int) length;
        this.integerValue = 0;
        switch (this.type) {
            case PARAM_MAX_IDLE_TIMEOUT, PARAM_MAX_UDP_PAYLOAD_SIZE, PARAM_INITIAL_MAX_DATA, PARAM_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL, PARAM_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE, PARAM_INITIAL_MAX_STREAM_DATA_UNI, PARAM_INITIAL_MAX_STREAMS_BIDI, PARAM_INITIAL_MAX_STREAMS_UNI, PARAM_ACK_DELAY_EXPONENT, PARAM_MAX_ACK_DELAY, PARAM_ACTIVE_CONNECTION_ID_LIMIT, PARAM_MAX_DATAGRAM_FRAME_SIZE -> {
                if (length == 0 || (1 << ((this.bytes[this.position] & 255) >>> 6)) != length) {
                    throw new IllegalArgumentException("Invalid integer length for transport parameter " + id);
                }
                this.integerValue = readInteger();
                if (this.type == PARAM_MAX_UDP_PAYLOAD_SIZE && this.integerValue < 1200) {
                    throw new IllegalArgumentException("max_udp_payload_size below 1200");
                }
                if (this.type == PARAM_ACK_DELAY_EXPONENT && this.integerValue > 20) {
                    throw new IllegalArgumentException("ack_delay_exponent exceeds 20");
                }
                if (this.type == PARAM_MAX_ACK_DELAY && this.integerValue >= (1L << 14)) {
                    throw new IllegalArgumentException("max_ack_delay must be below 16384");
                }
                if (this.type == PARAM_ACTIVE_CONNECTION_ID_LIMIT && this.integerValue < 2) {
                    throw new IllegalArgumentException("active_connection_id_limit below 2");
                }
                if ((this.type == PARAM_INITIAL_MAX_STREAMS_BIDI || this.type == PARAM_INITIAL_MAX_STREAMS_UNI) && this.integerValue > (1L << 60)) {
                    throw new IllegalArgumentException("Initial stream limit exceeds 2^60");
                }
            }
            case PARAM_ORIGINAL_DESTINATION_CID, PARAM_INITIAL_SOURCE_CID, PARAM_RETRY_SOURCE_CID -> {
                if (!this.readingServerParameters && this.type != PARAM_INITIAL_SOURCE_CID) {
                    throw new IllegalArgumentException("Client sent server-only connection ID parameter " + id);
                }
                if (length > 20) {
                    throw new IllegalArgumentException("Connection ID exceeds 20 bytes");
                }
                if (this.type == PARAM_INITIAL_SOURCE_CID && length == 0) {
                    this.emptyInitialCid = true;
                    if (this.seen.contains((long) PARAM_PREFERRED_ADDRESS)) {
                        throw new IllegalArgumentException("Preferred address with a zero-length initial connection ID");
                    }
                }
            }
            case PARAM_STATELESS_RESET_TOKEN -> {
                if (!this.readingServerParameters || length != 16) {
                    throw new IllegalArgumentException("stateless_reset_token requires a 16-byte server token");
                }
            }
            case PARAM_PREFERRED_ADDRESS -> {
                // IPv4 address and port (6), IPv6 address and port (18), CID length (1), CID, token (16).
                if (!this.readingServerParameters || this.emptyInitialCid || length < 42) {
                    throw new IllegalArgumentException("Invalid preferred_address");
                }
                int cidLength = this.bytes[this.position + 24] & 255;
                if (cidLength == 0 || cidLength > 20 || length != 25 + cidLength + 16) {
                    throw new IllegalArgumentException("Invalid preferred_address connection ID or token length");
                }
            }
            case PARAM_DISABLE_ACTIVE_MIGRATION -> {
                if (length != 0) {
                    throw new IllegalArgumentException("disable_active_migration must be empty");
                }
            }
        }
        this.position = this.valueStart + this.valueLength;
    }

    /** Retains only server parameters applicable to a future 0-RTT attempt. */
    public static Map<Integer, Long> rememberForEarlyData(byte[] bytes) {
        Map<Integer, Long> parameters = new HashMap<>();
        parameters.put(PARAM_MAX_IDLE_TIMEOUT, 0L);
        parameters.put(PARAM_MAX_UDP_PAYLOAD_SIZE, 65527L);
        parameters.put(PARAM_INITIAL_MAX_DATA, 0L);
        parameters.put(PARAM_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL, 0L);
        parameters.put(PARAM_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE, 0L);
        parameters.put(PARAM_INITIAL_MAX_STREAM_DATA_UNI, 0L);
        parameters.put(PARAM_INITIAL_MAX_STREAMS_BIDI, 0L);
        parameters.put(PARAM_INITIAL_MAX_STREAMS_UNI, 0L);
        parameters.put(PARAM_ACTIVE_CONNECTION_ID_LIMIT, 2L);
        parameters.put(PARAM_DISABLE_ACTIVE_MIGRATION, 0L);
        parameters.put(PARAM_MAX_DATAGRAM_FRAME_SIZE, 0L);
        QuicTransportParameterReader reader = new QuicTransportParameterReader(bytes, true);
        while (reader.hasNext()) {
            reader.next();
            if (parameters.containsKey(reader.type)) {
                long value = reader.type == PARAM_DISABLE_ACTIVE_MIGRATION ? 1L : reader.integerValue;
                parameters.put(reader.type, value);
            }
        }
        return Map.copyOf(parameters);
    }

    public static boolean permitsRememberedLimits(Map<Integer, Long> remembered, Map<Integer, Long> current) {
        return permitsRememberedLimits(remembered, current, true);
    }

    public static boolean permitsRememberedLimits(Map<Integer, Long> remembered, Map<Integer, Long> current, boolean serverPolicy) {
        if (remembered == null || !current.keySet().equals(remembered.keySet())) {
            return false;
        }
        for (var parameter : remembered.entrySet()) {
            long now = current.get(parameter.getKey());
            long previous = parameter.getValue();
            switch (parameter.getKey()) {
                case PARAM_INITIAL_MAX_DATA, PARAM_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL, PARAM_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE, PARAM_INITIAL_MAX_STREAM_DATA_UNI, PARAM_INITIAL_MAX_STREAMS_BIDI, PARAM_INITIAL_MAX_STREAMS_UNI, PARAM_ACTIVE_CONNECTION_ID_LIMIT, PARAM_MAX_DATAGRAM_FRAME_SIZE -> {
                    if (now < previous) {
                        return false;
                    }
                }
                case PARAM_MAX_UDP_PAYLOAD_SIZE -> {
                    if (serverPolicy && now < previous) {
                        return false;
                    }
                }
                default -> {
                    if (serverPolicy && now != previous) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    private long readInteger() {
        long[] decoded = QuicVarInt.decode(this.bytes, this.position);
        this.position += (int) decoded[1];
        return decoded[0];
    }

    public int getType() {
        return this.type;
    }

    public int getValueStart() {
        return this.valueStart;
    }

    public int getValueLength() {
        return this.valueLength;
    }

    public long getIntegerValue() {
        return this.integerValue;
    }
}
