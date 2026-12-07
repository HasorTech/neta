/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
/** Read-only TLS metadata for the current connection, including the optional peer SNI. */
public final class QuicTicketTlsInfo {
    private final String applicationProtocol;
    private final String serverName;
    private final String cipherSuite;

    QuicTicketTlsInfo(String applicationProtocol, String serverName, String cipherSuite) {
        this.applicationProtocol = applicationProtocol;
        this.serverName = serverName;
        this.cipherSuite = cipherSuite;
    }

    public String getApplicationProtocol() {
        return this.applicationProtocol;
    }

    public String getServerName() {
        return this.serverName;
    }

    public String getCipherSuite() {
        return this.cipherSuite;
    }
}