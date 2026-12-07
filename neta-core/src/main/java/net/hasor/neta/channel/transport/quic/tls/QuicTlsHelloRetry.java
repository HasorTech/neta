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
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.SortedMap;
import java.util.TreeMap;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsHandshakeEncoding.HT_CLIENT_HELLO;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsHandshakeEncoding.wrapHandshakeMessage;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsHelloExtensions.*;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsKeyExchange.GROUP_SECP256R1;

/** Retains the original ClientHello fields required to build or verify a retried ClientHello. */
final class QuicTlsHelloRetry {
    private byte[] firstClientHello;
    private byte[] originalHelloParameters;
    private byte[] originalPskIdentities;

    void rememberClientHello(byte[] hello) {
        this.firstClientHello = hello.clone();
    }

    void clearClientHello() {
        this.firstClientHello = null;
    }

    void rememberParameters(byte[] hello) throws GeneralSecurityException, QuicTlsAlertException {
        this.originalHelloParameters = stableClientHelloParameters(hello, false, null);
    }

    void verify(byte[] hello, QuicResumptionCache.Session selectedSession) throws GeneralSecurityException, QuicTlsAlertException {
        if (!MessageDigest.isEqual(this.originalHelloParameters, stableClientHelloParameters(hello, true, selectedSession))) {
            throw new QuicTlsAlertException(47, "Retried ClientHello changed handshake parameters");
        }
        clearParameters();
    }

    void clearParameters() {
        this.originalHelloParameters = null;
        this.originalPskIdentities = null;
    }

    private byte[] stableClientHelloParameters(byte[] hello, boolean retried, QuicResumptionCache.Session selectedSession) throws GeneralSecurityException, QuicTlsAlertException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        ByteBuffer input = ByteBuffer.wrap(hello);
        positionAtClientExtensions(input);
        digest.update(hello, 4, input.position() - 4);
        input.getShort();
        // Extension ordering is arbitrary except for pre_shared_key (already checked during parsing).
        SortedMap<Integer, Integer> positions = new TreeMap<>();
        ByteBuffer selectedTicket = retried && selectedSession != null ? ByteBuffer.wrap(selectedSession.ticket()) : null;
        boolean retainedSelectedTicket = false;
        while (input.hasRemaining()) {
            int start = input.position();
            int type = Short.toUnsignedInt(input.getShort());
            int length = Short.toUnsignedInt(input.getShort());
            if (type == EXT_PRE_SHARED_KEY) {
                int identities = Short.toUnsignedInt(input.getShort());
                if (retried) {
                    retainedSelectedTicket = checkRetriedPskIdentities(input.slice(input.position(), identities), selectedTicket);
                } else {
                    this.originalPskIdentities = Arrays.copyOfRange(hello, input.position(), input.position() + identities);
                }
            } else if (type != EXT_PADDING && type != EXT_EARLY_DATA && type != EXT_KEY_SHARE) {
                positions.put(type, start);
            }
            input.position(start + 4 + length);
        }
        if (selectedTicket != null && !retainedSelectedTicket) {
            throw new QuicTlsAlertException(47, "Retried ClientHello removed a compatible PSK identity");
        }
        for (int start : positions.values()) {
            int length = Short.toUnsignedInt(input.getShort(start + 2));
            digest.update(hello, start, 4 + length);
        }
        return digest.digest();
    }

    private boolean checkRetriedPskIdentities(ByteBuffer remaining, ByteBuffer selectedTicket) throws QuicTlsAlertException {
        if (this.originalPskIdentities == null) {
            throw new QuicTlsAlertException(47, "Retried ClientHello introduced a PSK offer");
        }
        ByteBuffer original = ByteBuffer.wrap(this.originalPskIdentities);
        boolean retainedSelectedTicket = false;
        while (remaining.hasRemaining()) {
            ByteBuffer identity = nextPskIdentity(remaining);
            retainedSelectedTicket |= identity.equals(selectedTicket);
            boolean found = false;
            while (original.hasRemaining()) {
                if (nextPskIdentity(original).equals(identity)) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                throw new QuicTlsAlertException(47, "Retried ClientHello introduced or reordered a PSK identity");
            }
        }
        return retainedSelectedTicket;
    }

    private static ByteBuffer nextPskIdentity(ByteBuffer fields) {
        int length = Short.toUnsignedInt(fields.getShort());
        ByteBuffer identity = fields.slice(fields.position(), length);
        fields.position(fields.position() + length + 4); // obfuscated_ticket_age can change.
        return identity;
    }

    byte[] buildClientHello(boolean newShare, byte[] cookie, QuicResumptionCache.Session session, QuicTlsKeyExchange keyExchange, Runnable discardExpiredOffer) throws Exception {
        // Copy the original handshake verbatim except for the requested extensions (RFC 8446 section 4.1.2).
        byte[] first = this.firstClientHello;
        if (first == null) {
            throw new QuicTlsAlertException(10, "HelloRetryRequest outside a client handshake");
        }
        ByteBuffer input = ByteBuffer.wrap(first);
        positionAtClientExtensions(input);
        int lengthPosition = input.position();
        input.getShort();
        ByteArrayOutputStream extensions = new ByteArrayOutputStream();
        while (input.hasRemaining()) {
            int start = input.position();
            int type = Short.toUnsignedInt(input.getShort());
            int length = Short.toUnsignedInt(input.getShort());
            input.position(input.position() + length);
            if (type == EXT_PRE_SHARED_KEY && cookie != null) {
                extensions.writeBytes(ByteBuffer.allocate(4).putShort((short) EXT_COOKIE).putShort((short) cookie.length).array());
                extensions.writeBytes(cookie);
                cookie = null;
            }
            if (type == EXT_PRE_SHARED_KEY && session != null) {
                long now = System.nanoTime();
                if (session.expired(now)) {
                    discardExpiredOffer.run();
                    throw new QuicTlsAlertException(40, "Resumption ticket expired during HelloRetryRequest");
                }
                byte[] offer = Arrays.copyOfRange(first, start, start + 4 + length);
                int ageOffset = 8 + session.ticket().length;
                ByteBuffer.wrap(offer).putInt(ageOffset, (int) session.obfuscatedAge(now));
                extensions.writeBytes(offer);
            } else if (newShare && type == EXT_KEY_SHARE) {
                keyExchange.generateP256(null);
                byte[] point = keyExchange.publicKey();
                extensions.writeBytes(ByteBuffer.allocate(10).putShort((short) EXT_KEY_SHARE).putShort((short) (6 + point.length)).putShort((short) (4 + point.length)).putShort((short) GROUP_SECP256R1).putShort((short) point.length).array());
                extensions.writeBytes(point);
                keyExchange.discardX25519Scalar();
            } else {
                extensions.write(first, start, 4 + length);
            }
        }
        if (cookie != null) {
            extensions.writeBytes(ByteBuffer.allocate(4).putShort((short) EXT_COOKIE).putShort((short) cookie.length).array());
            extensions.writeBytes(cookie);
        }
        if (extensions.size() > 65535) {
            throw new QuicTlsAlertException(80, "Retried ClientHello exceeds TLS extension limit");
        }
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.write(first, 4, lengthPosition - 4);
        body.write(extensions.size() >>> 8);
        body.write(extensions.size());
        extensions.writeTo(body);
        return wrapHandshakeMessage(HT_CLIENT_HELLO, body.toByteArray());
    }
}
