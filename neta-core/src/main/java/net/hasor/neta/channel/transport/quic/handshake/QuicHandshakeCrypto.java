/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.handshake;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicException;
import net.hasor.neta.channel.transport.quic.QuicFrameType;
import net.hasor.neta.channel.transport.quic.frame.QuicFrameException;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsAlertException;

/** Decodes CRYPTO fragments and reads complete TLS flights from reassembled bytes. */
public final class QuicHandshakeCrypto {
    private QuicHandshakeCrypto() {
    }

    public static byte[] readFlight(QuicCryptoReassembler buffer, int... messageTypes) throws QuicException, QuicTlsAlertException {
        int pos = 0;
        for (int messageType : messageTypes) {
            if (buffer.contiguousLength() - pos < 4) {
                return null;
            }
            if (messageType < 0 && buffer.byteAt(pos) != -messageType) {
                continue;
            }
            if (buffer.byteAt(pos) != Math.abs(messageType)) {
                throw new QuicTlsAlertException(10, "Unexpected TLS handshake message");
            }

            int msgLen = (buffer.byteAt(pos + 1) << 16) | (buffer.byteAt(pos + 2) << 8) | buffer.byteAt(pos + 3);
            int msgEnd = pos + 4 + msgLen;
            if (msgEnd > QuicCryptoReassembler.DEFAULT_LIMIT) {
                throw new QuicFrameException(QuicFrameType.CRYPTO, QuicErrorCode.CRYPTO_BUFFER_EXCEEDED, "TLS handshake flight exceeds CRYPTO buffer limit", null);
            }
            if (msgEnd > buffer.contiguousLength()) {
                return null;
            }

            pos = msgEnd;
        }

        try {
            return buffer.copyPrefix(pos);
        } catch (QuicException failure) {
            throw new QuicFrameException(QuicFrameType.CRYPTO, failure.getErrorCode(), failure.getMessage(), failure);
        }
    }

    public static boolean receive(QuicCryptoReassembler buffer, byte[] payload) throws QuicException {
        boolean found = false;
        int position = 0;

        try {
            while (position < payload.length) {
                long[] frame = QuicControlFrames.parseCryptoFrame(payload, position);
                if (frame == null) {
                    break;
                }

                int start = (int) frame[1];
                if (frame[2] > payload.length - start) {
                    throw new QuicException(QuicErrorCode.FRAME_ENCODING_ERROR, "Truncated CRYPTO data");
                }

                int length = (int) frame[2];
                buffer.append(frame[0], payload, start, length);
                position = start + length;
                found = true;
            }
        } catch (QuicException failure) {
            throw new QuicFrameException(QuicFrameType.CRYPTO, failure.getErrorCode(), failure.getMessage(), failure);
        } catch (IllegalArgumentException | IndexOutOfBoundsException failure) {
            throw new QuicFrameException(QuicFrameType.CRYPTO, QuicErrorCode.FRAME_ENCODING_ERROR, "Malformed CRYPTO frame", failure);
        }
        return found;
    }

}
