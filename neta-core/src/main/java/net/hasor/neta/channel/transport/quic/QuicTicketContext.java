/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.net.SocketAddress;

/** Immutable connection metadata for a server-side ticket operation. */
public final class QuicTicketContext {
    private final QuicVersion       version;
    private final SocketAddress     remoteAddress;
    private final QuicTicketTlsInfo tls;

    QuicTicketContext(QuicVersion version, SocketAddress remoteAddress, QuicTicketTlsInfo tls) {
        this.version = version;
        this.remoteAddress = remoteAddress;
        this.tls = tls;
    }

    public QuicVersion getVersion() {
        return this.version;
    }

    public SocketAddress getRemoteAddress() {
        return this.remoteAddress;
    }

    /** TLS metadata when available. Private plaintext QUIC currently issues no tickets. */
    public QuicTicketTlsInfo getTls() {
        return this.tls;
    }
}
