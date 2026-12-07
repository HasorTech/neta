/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicConnectionIdRouteRollbackTest {
    @Test
    void tokenFailureUnregistersAlreadyReservedRoute() {
        Set<ByteBuffer> routes = new HashSet<>();
        QuicConnectionIdManager manager = manager();
        manager.setLocalRoutes(cid -> routes.add(ByteBuffer.wrap(cid.clone())), cid -> routes.remove(ByteBuffer.wrap(cid)), cid -> {
            throw new IllegalStateException("listener closed");
        });

        assertThrows(IllegalStateException.class, manager::issueNewConnectionId);
        assertTrue(routes.isEmpty(), "failed token derivation must not leave a reserved route");
    }

    @Test
    void tokenFailureDoesNotConsumeSequenceNumber() {
        Set<ByteBuffer> routes = new HashSet<>();
        QuicConnectionIdManager manager = manager();
        manager.setLocalRoutes(cid -> routes.add(ByteBuffer.wrap(cid.clone())), cid -> routes.remove(ByteBuffer.wrap(cid)), cid -> {
            throw new IllegalStateException("listener closed");
        });
        assertThrows(IllegalStateException.class, manager::issueNewConnectionId);

        manager.setLocalRoutes(cid -> routes.add(ByteBuffer.wrap(cid.clone())), cid -> routes.remove(ByteBuffer.wrap(cid)), cid -> new byte[16]);
        byte[] frame = manager.issueNewConnectionId();
        assertNotNull(frame);
        assertEquals(QuicFrameType.NEW_CONNECTION_ID, frame[0] & 255);
        assertEquals(1, QuicVarInt.decode(frame, 1)[0], "failed issuance must not consume a sequence number");
    }

    private static QuicConnectionIdManager manager() {
        return new QuicConnectionIdManager(new byte[] { 9, 8 }, new byte[] { 7, 6 }, 8);
    }
}
