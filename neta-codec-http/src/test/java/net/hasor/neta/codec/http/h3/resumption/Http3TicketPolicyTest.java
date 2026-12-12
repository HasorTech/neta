/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h3.resumption;
import java.util.Optional;
import net.hasor.neta.channel.transport.quic.QuicTicketContext;
import net.hasor.neta.channel.transport.quic.QuicTicketTlsInfo;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.http.h3.Http3TicketPolicy;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class Http3TicketPolicyTest {
    @Test
    void snapshotsAdvertisedSettingsAtConstructionAndScopesThemToH3() {
        var h3 = context("h3");
        var rpc = context("my-rpc");
        var settings = new Http3Settings().qpackMaxTableCapacity(32);
        var previous = new Http3TicketPolicy(settings);
        var issued = previous.decideTicket(h3);
        byte[] saved = issued.snapshot().orElseThrow();
        settings.qpackMaxTableCapacity(64);
        var current = new Http3TicketPolicy(settings);

        assertTrue(issued.isAllowed());
        var rpcDecision = previous.decideTicket(rpc);
        assertFalse(rpcDecision.isAllowed());
        assertTrue(rpcDecision.snapshot().isEmpty());

        assertTrue(previous.acceptRemoteTicket(h3, Optional.of(saved)));
        assertFalse(current.acceptRemoteTicket(h3, Optional.of(saved)));
        assertFalse(previous.acceptRemoteTicket(h3, Optional.empty()));
        assertFalse(previous.acceptRemoteTicket(rpc, Optional.of(saved)));

        byte[] returned = issued.snapshot().orElseThrow();
        returned[0] ^= 1;
        assertArrayEquals(saved, issued.snapshot().orElseThrow());
    }

    private static QuicTicketContext context(String alpn) {
        return new QuicTicketContext(QuicVersion.V1, null, new QuicTicketTlsInfo(alpn, "localhost", "TLS_AES_128_GCM_SHA256"));
    }
}
