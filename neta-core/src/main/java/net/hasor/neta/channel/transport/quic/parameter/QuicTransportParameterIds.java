/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.parameter;

/** Transport parameter identifiers from RFC 9000 §18.2 and RFC 9221. */
public final class QuicTransportParameterIds {
    public static final int PARAM_ORIGINAL_DESTINATION_CID            = 0x00; // The server must include this.
    public static final int PARAM_MAX_IDLE_TIMEOUT                    = 0x01;
    public static final int PARAM_STATELESS_RESET_TOKEN               = 0x02; // Server-only; 16 bytes.
    public static final int PARAM_MAX_UDP_PAYLOAD_SIZE                = 0x03;
    public static final int PARAM_INITIAL_MAX_DATA                    = 0x04;
    public static final int PARAM_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL  = 0x05;
    public static final int PARAM_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE = 0x06;
    public static final int PARAM_INITIAL_MAX_STREAM_DATA_UNI         = 0x07;
    public static final int PARAM_INITIAL_MAX_STREAMS_BIDI            = 0x08;
    public static final int PARAM_INITIAL_MAX_STREAMS_UNI             = 0x09;
    public static final int PARAM_ACK_DELAY_EXPONENT                  = 0x0a;
    public static final int PARAM_MAX_ACK_DELAY                       = 0x0b;
    public static final int PARAM_DISABLE_ACTIVE_MIGRATION            = 0x0c; // Zero-length flag.
    public static final int PARAM_PREFERRED_ADDRESS                   = 0x0d;
    public static final int PARAM_ACTIVE_CONNECTION_ID_LIMIT          = 0x0e;
    public static final int PARAM_INITIAL_SOURCE_CID                  = 0x0f; // Both peers must include this.
    public static final int PARAM_RETRY_SOURCE_CID                    = 0x10; // Server-only, when a Retry was issued.
    public static final int PARAM_MAX_DATAGRAM_FRAME_SIZE             = 0x20;

    private QuicTransportParameterIds() {
    }
}
