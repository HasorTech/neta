/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import static org.junit.jupiter.api.Assertions.*;

public final class KwikVersionTrace extends NullLogger {
    private final TransportParameterTrace                 offered;
    private final CompletableFuture<ConnectionCloseFrame> close = new CompletableFuture<>();

    public KwikVersionTrace(QuicVersion version, Role sender) {
        offered = new TransportParameterTrace(version, sender, true);
    }

    @Override
    public void sent(Instant time, List<QuicPacket> packets) {
        offered.sent(time, packets);
    }

    @Override
    public void received(Instant time, int datagram, QuicPacket packet) {
        for (var frame : packet.getFrames()) {
            if (frame instanceof ConnectionCloseFrame closing) {
                close.complete(closing);
            }
        }
    }

    public void verify(Version chosen, List<Version> available, long errorCode) throws Exception {
        var parameters = offered.awaitParameters().getVersionInformation();
        if (chosen == null) {
            assertNull(parameters);
        } else {
            assertNotNull(parameters);
            assertEquals(chosen, parameters.getChosenVersion());
            assertEquals(available, parameters.getOtherVersions());
        }
        var closing = close.get(3, TimeUnit.SECONDS);
        assertTrue(closing.hasTransportError());
        assertEquals(errorCode, closing.getErrorCode());
    }
}
