/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.SocketAddress;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;

final class QuicTlsTicketPolicy {
    private QuicTlsTicketPolicy() {
    }

    static void configure(QuicTlsEngine tls, QuicTicketPolicy policy, SocketAddress remote) {
        tls.configureTicketPolicy(policy, (version, alpn, sni) -> new QuicTicketContext(version, remote, new QuicTicketTlsInfo(alpn, sni, "TLS_AES_128_GCM_SHA256")));
    }
}
