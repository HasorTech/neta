/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.tls;
/** TLS 1.3 extension placement (RFC 8446 section 4.2 and RFC 9001 section 8.2). */
enum QuicTlsExtensionContext {
    CLIENT_HELLO,
    SERVER_HELLO,
    HELLO_RETRY_REQUEST,
    ENCRYPTED_EXTENSIONS,
    CERTIFICATE_REQUEST,
    CERTIFICATE,
    NEW_SESSION_TICKET;

    static final int EXT_POST_HANDSHAKE_AUTH = 0x0031;

    boolean permits(int type) {
        return switch (type) {
            // server_name, max_fragment_length, supported_groups, use_srtp, heartbeat,
            // ALPN, client/server certificate type and QUIC transport parameters
            case 0, 1, 10, 14, 15, 16, 19, 20, 57 -> this == CLIENT_HELLO || this == ENCRYPTED_EXTENSIONS;
            // status_request and signed_certificate_timestamp
            case 5, 18 -> this == CLIENT_HELLO || this == CERTIFICATE_REQUEST || this == CERTIFICATE;
            // signature_algorithms, certificate_authorities and signature_algorithms_cert
            case 13, 47, 50 -> this == CLIENT_HELLO || this == CERTIFICATE_REQUEST;
            // legacy status_request_v2, padding, psk_key_exchange_modes and post_handshake_auth
            case 17, 21, 45, EXT_POST_HANDSHAKE_AUTH -> this == CLIENT_HELLO;
            case 41 -> this == CLIENT_HELLO || this == SERVER_HELLO; // pre_shared_key
            case 42 -> this == CLIENT_HELLO || this == ENCRYPTED_EXTENSIONS || this == NEW_SESSION_TICKET; // early_data
            case 43, 51 -> this == CLIENT_HELLO || this == SERVER_HELLO || this == HELLO_RETRY_REQUEST;
            case 44 -> this == CLIENT_HELLO || this == HELLO_RETRY_REQUEST; // cookie
            case 48 -> this == CERTIFICATE_REQUEST; // oid_filters
            default -> true; // Each message handles unrecognized or unsolicited extensions separately.
        };
    }
}
