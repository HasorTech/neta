/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.net.SocketAddress;

/** Immutable connection metadata for a local or remote ticket operation. */
public record QuicTicketContext(QuicVersion version, SocketAddress remoteAddress, QuicTicketTlsInfo tls) {

    /** TLS metadata when available. Private plaintext QUIC currently issues no tickets. */
    @Override
    public QuicTicketTlsInfo tls() {
        return this.tls;
    }
}
