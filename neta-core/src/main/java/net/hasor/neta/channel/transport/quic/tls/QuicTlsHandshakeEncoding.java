/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;

/** TLS handshake message framing and unsigned vector lengths. */
final class QuicTlsHandshakeEncoding {
    static final int HT_CLIENT_HELLO         = 0x01;
    static final int HT_ENCRYPTED_EXTENSIONS = 0x08;

    static void writeUint16(ByteArrayOutputStream out, int value) {
        out.write(value >>> 8);
        out.write(value);
    }

    static byte[] wrapHandshakeMessage(int type, byte[] body) {
        byte[] msg = new byte[4 + body.length];
        msg[0] = (byte) type;
        msg[1] = (byte) ((body.length >> 16) & 0xFF);
        msg[2] = (byte) ((body.length >> 8) & 0xFF);
        msg[3] = (byte) (body.length & 0xFF);
        System.arraycopy(body, 0, msg, 4, body.length);
        return msg;
    }

    static int readUint24(ByteBuffer fields) {
        return Byte.toUnsignedInt(fields.get()) << 16 | Short.toUnsignedInt(fields.getShort());
    }
}
