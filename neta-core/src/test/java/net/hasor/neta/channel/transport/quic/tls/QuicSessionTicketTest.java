/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.nio.ByteBuffer;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.QuicException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class QuicSessionTicketTest {
    @Test
    void acceptsMinimumAndMaximumFields() throws Exception {
        QuicTlsSessionTicket.validateNewSessionTicket(ticket(0, 1, new byte[0]));
        byte[] unknown = new byte[65534];
        ByteBuffer.wrap(unknown).putShort((short) 0xfefe).putShort((short) (unknown.length - 4));
        byte[] maximum = ticket(255, 65535, unknown);
        QuicTlsSessionTicket.validateNewSessionTicket(maximum);
        assertEquals(306, assertThrows(QuicException.class, () -> QuicTlsSessionTicket.checkTicketBodyLength(maximum.length + 1)).getErrorCode());
    }

    @Test
    void rejectsIncompleteLengthsAndEmptyIdentity() {
        byte[] full = ticket(3, 5, new byte[] { 0, 42, 0, 4, -1, -1, -1, -1 });
        for (int end = 0; end < full.length; end++) {
            rejects(306, Arrays.copyOf(full, end));
        }
        rejects(306, ticket(1, 0, new byte[0]));
        rejects(306, ticket(0, 1, new byte[] { 0, 42, 0, 3, -1, -1, -1 }));
        rejects(306, ticket(0, 1, new byte[] { 0, 42, 0, 4, -1, -1, -1 }));
    }

    @Test
    void checksExtensionContextDuplicatesAndQuicLimit() throws Exception {
        byte[] mixed = { (byte) 0xfe, 1, 0, 0, 0, 42, 0, 4, -1, -1, -1, -1 };
        QuicTlsSessionTicket.validateNewSessionTicket(ticket(0, 1, mixed));
        mixed[mixed.length - 1] = -2;
        rejects(10, ticket(0, 1, mixed));
        rejects(303, ticket(0, 1, new byte[] { 0, 21, 0, 1, 0 }));
        rejects(303, ticket(0, 1, new byte[] { 0, 16, 0, 0 }));
        rejects(303, ticket(0, 1, new byte[] { 0, 17, 0, 0 }));
        rejects(303, ticket(0, 1, new byte[] { 0, 47, 0, 0 }));
        rejects(303, ticket(0, 1, new byte[] { 0, 48, 0, 2, 0, 0 }));
        rejects(303, ticket(0, 1, new byte[] { 0, 49, 0, 0 }));
        rejects(303, ticket(0, 1, new byte[] { 0, 50, 0, 0 }));
        rejects(303, ticket(0, 1, new byte[] { 1, 1, 0, 0, 1, 1, 0, 0 }));
    }

    private static byte[] ticket(int nonceLength, int ticketLength, byte[] extensions) {
        ByteBuffer body = ByteBuffer.allocate(13 + nonceLength + ticketLength + extensions.length);
        body.putInt(3600).putInt(1).put((byte) nonceLength).put(new byte[nonceLength]);
        body.putShort((short) ticketLength).put(new byte[ticketLength]);
        return body.putShort((short) extensions.length).put(extensions).array();
    }

    private static void rejects(int code, byte[] body) {
        QuicException failure = assertThrows(QuicException.class, () -> QuicTlsSessionTicket.validateNewSessionTicket(body));
        assertEquals(code, failure.getErrorCode());
    }
}
