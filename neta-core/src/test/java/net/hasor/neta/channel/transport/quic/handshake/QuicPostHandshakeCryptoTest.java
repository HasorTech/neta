/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.handshake;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import tech.kwik.agent15.handshake.NewSessionTicketMessage;
import static org.junit.jupiter.api.Assertions.*;

class QuicPostHandshakeCryptoTest {
    @Test
    void reorderedTicketRetainsSpaceUntilTheGapIsFilledThenReleasesIt() throws Exception {
        var crypto = new QuicPostHandshakeCrypto(true, true);
        byte[] message = new NewSessionTicketMessage(3600, 123, new byte[] { 1 }, new byte[8400]).getBytes();
        List<byte[]> tickets = new ArrayList<>();
        int chunk = 900;
        for (int offset = (message.length - 1) / chunk * chunk; offset > 0; offset -= chunk) {
            assertTrue(crypto.receive(offset, message, offset, Math.min(chunk, message.length - offset), tickets::add));
        }
        assertTrue(crypto.retainedCapacity() > 4096);
        assertTrue(tickets.isEmpty());

        assertTrue(crypto.receive(0, message, 0, chunk, tickets::add));
        assertEquals(0, crypto.retainedCapacity());
        assertEquals(1, tickets.size());
        assertArrayEquals(Arrays.copyOfRange(message, 4, message.length), tickets.get(0));
    }
}
