/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.nio.ByteBuffer;
import java.util.BitSet;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicException;

/** NewSessionTicket bounds and QUIC-specific TLS extension checks. */
public final class QuicTlsSessionTicket {
    private static final int EXT_EARLY_DATA = 0x002a;

    public static void checkTicketBodyLength(int length) throws QuicException {
        // RFC 8446 §4.6.1: lifetime, age_add, nonce, nonempty ticket and extension vector.
        int maxBody = 8 + 1 + 255 + 2 + 65535 + 2 + 65534;
        if (length < 14 || length > maxBody) {
            throw invalidTicket();
        }
    }

    public static boolean validateNewSessionTicket(byte[] body) throws QuicException {
        checkTicketBodyLength(body.length);
        ByteBuffer fields = ByteBuffer.wrap(body);
        fields.position(8);
        skipTicketField(fields, Byte.toUnsignedInt(fields.get()));
        if (fields.remaining() < 2) {
            throw invalidTicket();
        }
        int ticketLength = Short.toUnsignedInt(fields.getShort());
        if (ticketLength == 0) {
            throw invalidTicket();
        }
        skipTicketField(fields, ticketLength);
        if (fields.remaining() < 2) {
            throw invalidTicket();
        }
        int extensionsLength = Short.toUnsignedInt(fields.getShort());
        if (extensionsLength == 65535 || extensionsLength != fields.remaining()) {
            throw invalidTicket();
        }

        BitSet seen = new BitSet();
        while (fields.hasRemaining()) {
            if (fields.remaining() < 4) {
                throw invalidTicket();
            }
            int type = Short.toUnsignedInt(fields.getShort());
            int size = Short.toUnsignedInt(fields.getShort());
            if (size > fields.remaining()) {
                throw invalidTicket();
            }
            if (seen.get(type)) {
                throw new QuicException(QuicErrorCode.CRYPTO_ERROR_BASE + 47, "Duplicate NewSessionTicket extension");
            }
            seen.set(type);
            switch (type) {
                case EXT_EARLY_DATA: // TLS early_data, RFC 9001 §4.6.1
                    if (size != 4) {
                        throw invalidTicket();
                    }
                    if (fields.getInt() != -1) {
                        throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Invalid max_early_data_size in QUIC ticket");
                    }
                    break;
                default:
                    if (!QuicTlsExtensionContext.NEW_SESSION_TICKET.permits(type)) {
                        throw new QuicException(QuicErrorCode.CRYPTO_ERROR_BASE + 47, "Unexpected NewSessionTicket extension");
                    }
                    skipTicketField(fields, size);
            }
        }
        return seen.get(EXT_EARLY_DATA);
    }

    private static void skipTicketField(ByteBuffer fields, int length) throws QuicException {
        if (length > fields.remaining()) {
            throw invalidTicket();
        }
        fields.position(fields.position() + length);
    }

    private static QuicException invalidTicket() {
        return new QuicException(QuicErrorCode.CRYPTO_ERROR_BASE + 50, "Invalid NewSessionTicket encoding");
    }

}
