/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;

import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import net.hasor.neta.channel.transport.quic.crypto.QuicCipher;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;

/**
 * Low-level encoding and decoding helper for QUIC long-header and short-header packets.
 * <p>This utility is responsible for parsing packet outer structures, applying or removing
 * header protection, decrypting payloads, and building encrypted packets for the handshake
 * phase and the 1-RTT data phase.
 * <p><b>The packet forms handled here are as follows:</b>
 * <pre>
 *   Long Header packet
 *     + first byte + version + dcid + scid + [token] + length + pn + ciphertext
 *   Short Header packet
 *     + first byte + dcid + pn + ciphertext
 * </pre>
 * <p>Frame parsing inside decrypted payloads is mostly handled elsewhere; this class focuses on
 * packet encapsulation concerns.
 * @author 赵永春 (zyc@hasor.net)
 */
final class QuicPacket {
    public static final int TYPE_INITIAL   = 0x00;
    public static final int TYPE_0RTT      = 0x01;
    public static final int TYPE_HANDSHAKE = 0x02;
    public static final int TYPE_RETRY     = 0x03;
    public static final int TYPE_1RTT      = 0x10;

    private QuicPacket() {
    }

    /**
     * Determines whether the first byte indicates a Long Header packet.
     */
    public static boolean isLongHeader(byte[] data) {
        return (data[0] & 0x80) != 0;
    }

    /**
     * Determines whether the first byte indicates a Long Header packet.
     */
    public static boolean isLongHeader(byte firstByte) {
        return (firstByte & 0x80) != 0;
    }

    /**
     * Extracts the raw Long Header packet type from the first byte without version mapping.
     */
    public static int longHeaderType(byte firstByte) {
        return (firstByte & 0x30) >> 4;
    }

    /**
     * Obtains the logical packet type from the Long Header first byte using the version-specific
     * mapping from wire type to logical type.
     */
    public static int longHeaderType(byte firstByte, QuicVersion version) {
        int wireType = (firstByte & 0x30) >> 4;
        return version.wireToLogicalType(wireType);
    }

    /**
     * Parses a Long Header packet structure without decrypting it; returns null if the data is
     * too short.
     */
    public static ParsedPacket parseLongHeader(byte[] data, int offset, int length) {
        ParsedPacket packet = parseLongHeaderInDatagram(data, offset, length);
        return packet == null || packet.discardLongHeader ? null : packet;
    }

    // Keep the packet boundary even when a known-version header requires discarding this packet.
    static ParsedPacket parseLongHeaderInDatagram(byte[] data, int offset, int length) {
        if (data == null || offset < 0 || length < 7 || offset > data.length - length || !isLongHeader(data[offset])) {
            return null;
        }

        ParsedPacket pkt = new ParsedPacket();
        int end = offset + length;
        int pos = offset;
        byte firstByte = data[pos++];
        pkt.packetType = longHeaderType(firstByte);
        pkt.version = ((data[pos] & 0xFF) << 24) | ((data[pos + 1] & 0xFF) << 16) | ((data[pos + 2] & 0xFF) << 8) | (data[pos + 3] & 0xFF);
        pos += 4;
        // Convert the wire packet type to the logical type based on the QUIC version; v2 uses a different mapping order.
        QuicVersion ver = QuicVersion.fromVersion(pkt.version);
        if (ver != null) {
            pkt.packetType = ver.wireToLogicalType(pkt.packetType);
            pkt.discardLongHeader = (firstByte & 0x40) == 0;
        }
        int dcidLen = data[pos++] & 0xFF;
        if (dcidLen >= end - pos) {
            return null;
        }

        pkt.dcid = new byte[dcidLen];
        System.arraycopy(data, pos, pkt.dcid, 0, dcidLen);
        pos += dcidLen;
        int scidLen = data[pos++] & 0xFF;
        if (scidLen > end - pos) {
            return null;
        }

        if (ver != null && (dcidLen > 20 || scidLen > 20)) {
            pkt.discardLongHeader = true;
        }
        pkt.scid = new byte[scidLen];
        System.arraycopy(data, pos, pkt.scid, 0, scidLen);
        pos += scidLen;
        if (ver == null || pkt.packetType == TYPE_RETRY) {
            // Only the version and CIDs are invariant. Neither this body nor Retry has a v1 Length field.
            if (ver == null) {
                pkt.packetType = -1;
            }
            pkt.headerLength = pos;
            pkt.payloadLength = end - pos;
            return pkt;
        }
        if (pkt.packetType == TYPE_INITIAL) {
            if (pos >= end) {
                return null;
            }

            long[] tokenLenResult;
            try {
                tokenLenResult = QuicVarInt.decode(data, pos);
            } catch (IllegalArgumentException e) {
                return null;
            }
            pos += (int) tokenLenResult[1];
            if (tokenLenResult[0] > end - pos) {
                return null;
            }

            int tokenLen = (int) tokenLenResult[0];
            pkt.token = new byte[tokenLen];
            if (tokenLen > 0) {
                System.arraycopy(data, pos, pkt.token, 0, tokenLen);
            }
            pos += tokenLen;
        } else {
            pkt.token = new byte[0];
        }
        if (pos >= end) {
            return null;
        }

        if ((1 << ((data[pos] & 0xff) >>> 6)) > end - pos) {
            return null;
        }
        long[] lengthResult = QuicVarInt.decode(data, pos);
        int pnOffset = pos + (int) lengthResult[1];
        if (lengthResult[0] > end - pnOffset) {
            return null;
        }
        int pktLength = (int) lengthResult[0];
        pkt.headerLength = pnOffset;
        pkt.payloadLength = pktLength;
        return pkt;
    }

    /**
     * Removes header protection from a Long Header packet and decrypts the payload; returns true
     * on success.
     */
    public static boolean decryptLongHeaderPacket(byte[] data, int offset, ParsedPacket parsed, byte[] key, byte[] iv, byte[] hp, long largestPn) {
        return decryptLongHeaderPacket(data, offset, parsed, key, iv, hp, QuicCipher.TLS_AES_128_GCM_SHA256, largestPn);
    }

    /** Decrypts a Long Header packet with the negotiated cipher. */
    public static boolean decryptLongHeaderPacket(byte[] data, int offset, ParsedPacket parsed, byte[] key, byte[] iv, byte[] hp, QuicCipher cipher, long largestPn) {
        try {
            int pnOffset = parsed.headerLength;
            parsed.pnLength = QuicCrypto.removeHeaderProtection(data, offset, pnOffset + parsed.payloadLength, pnOffset, hp, cipher, true);
            long truncatedPn = 0;
            for (int i = 0; i < parsed.pnLength; i++) {
                truncatedPn = (truncatedPn << 8) | (data[pnOffset + i] & 0xFF);
            }
            parsed.packetNumber = decodePacketNumber(truncatedPn, parsed.pnLength, largestPn);
            int aadLength = pnOffset + parsed.pnLength;
            byte[] aad = new byte[aadLength - offset];
            System.arraycopy(data, offset, aad, 0, aad.length);
            int encStart = pnOffset + parsed.pnLength;
            int encLength = parsed.payloadLength - parsed.pnLength;
            byte[] encrypted = new byte[encLength];
            System.arraycopy(data, encStart, encrypted, 0, encLength);
            byte[] nonce = QuicCrypto.createNonce(iv, parsed.packetNumber);
            parsed.payload = QuicCrypto.aeadDecrypt(cipher, key, nonce, encrypted, aad);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Parses and decrypts a Short Header (1-RTT) packet; returns null on failure.
     */
    public static ParsedPacket decryptShortHeaderPacket(byte[] data, int offset, int length, int dcidLen, byte[] key, byte[] iv, byte[] hp, long largestPn) {
        return decryptShortHeaderPacket(data, offset, length, dcidLen, key, iv, hp, QuicCipher.TLS_AES_128_GCM_SHA256, largestPn);
    }

    /** Decrypts a Short Header packet with the negotiated cipher. */
    public static ParsedPacket decryptShortHeaderPacket(byte[] data, int offset, int length, int dcidLen, byte[] key, byte[] iv, byte[] hp, QuicCipher cipher, long largestPn) {
        ParsedPacket pkt = unprotectShortHeader(data, offset, length, dcidLen, hp, cipher, largestPn);
        if (pkt == null) {
            return null;
        }

        byte[] plaintext = decryptShortPayload(pkt, key, iv, cipher);
        if (plaintext == null) {
            return null;
        }

        pkt.payload = plaintext;
        return pkt;
    }

    static ParsedPacket unprotectShortHeader(byte[] data, int offset, int length, int dcidLen, byte[] hp, long largestPn) {
        return unprotectShortHeader(data, offset, length, dcidLen, hp, QuicCipher.TLS_AES_128_GCM_SHA256, largestPn);
    }

    static ParsedPacket unprotectShortHeader(byte[] data, int offset, int length, int dcidLen, byte[] hp, QuicCipher cipher, long largestPn) {
        try {
            boolean invalidPacketRange = offset < 0 || length > data.length - offset;
            if (invalidPacketRange || dcidLen < 0 || dcidLen > 20 || length < 1 + dcidLen + 4 + 16 || (data[offset] & 0xc0) != 0x40) {
                return null;
            }

            data = Arrays.copyOfRange(data, offset, offset + length);
            offset = 0;
            ParsedPacket pkt = new ParsedPacket();
            pkt.packetType = TYPE_1RTT;
            pkt.version = 0;
            int pos = offset + 1;
            pkt.dcid = new byte[dcidLen];
            System.arraycopy(data, pos, pkt.dcid, 0, dcidLen);
            pos += dcidLen;
            int pnOffset = pos;
            pkt.pnLength = QuicCrypto.removeHeaderProtection(data, offset, offset + length, pnOffset, hp, cipher, false);
            long truncatedPn = 0;
            for (int i = 0; i < pkt.pnLength; i++) {
                truncatedPn = (truncatedPn << 8) | (data[pnOffset + i] & 0xFF);
            }
            pkt.packetNumber = decodePacketNumber(truncatedPn, pkt.pnLength, largestPn);
            int aadLength = pnOffset + pkt.pnLength - offset;
            byte[] aad = new byte[aadLength];
            System.arraycopy(data, offset, aad, 0, aadLength);
            int encStart = pnOffset + pkt.pnLength;
            int encLength = offset + length - encStart;
            byte[] encrypted = new byte[encLength];
            System.arraycopy(data, encStart, encrypted, 0, encLength);
            pkt.headerBytes = aad;
            pkt.payload = encrypted;
            pkt.headerLength = pnOffset - offset + pkt.pnLength;
            return pkt;
        } catch (Exception e) {
            return null;
        }
    }

    static byte[] decryptShortPayload(ParsedPacket pkt, byte[] key, byte[] iv) {
        return decryptShortPayload(pkt, key, iv, QuicCipher.TLS_AES_128_GCM_SHA256);
    }

    static byte[] decryptShortPayload(ParsedPacket pkt, byte[] key, byte[] iv, QuicCipher cipher) {
        try {
            return QuicCrypto.aeadDecrypt(cipher, key, QuicCrypto.createNonce(iv, pkt.packetNumber), pkt.payload, pkt.headerBytes);
        } catch (Exception failure) {
            return null;
        }
    }

    /**
     * Builds an encrypted Long Header packet protected with AEAD; Initial packets can be padded
     * with PADDING as needed.
     * The packet type is a logical TYPE_* constant, not the version-specific wire encoding.
     */
    public static byte[] buildLongHeaderPacket(int packetType, int version, byte[] dcid, byte[] scid, byte[] token, long packetNumber, byte[] payload, byte[] key, byte[] iv, byte[] hp, int minSize) throws Exception {
        QuicVersion definition = QuicVersion.fromVersion(version);
        int wireType = definition != null ? definition.logicalToWireType(packetType) : packetType;
        return buildLongHeaderPacket(packetType, wireType, version, dcid, scid, token, packetNumber, packetNumberLength(packetNumber), payload, key, iv, hp, minSize);
    }

    private static int longHeaderPrefixSize(int packetType, byte[] dcid, byte[] scid, byte[] token) {
        int size = 7 + dcid.length + scid.length;
        if (packetType == TYPE_INITIAL) {
            int length = token == null ? 0 : token.length;
            size += QuicVarInt.encodedLength(length) + length;
        }
        return size;
    }

    private static int writeLongHeaderPrefix(byte[] packet, int packetType, int wireType, int version, byte[] dcid, byte[] scid, byte[] token, int pnLength) {
        int pos = 0;
        packet[pos++] = (byte) (0xC0 | (wireType << 4) | (pnLength - 1));
        packet[pos++] = (byte) (version >> 24);
        packet[pos++] = (byte) (version >> 16);
        packet[pos++] = (byte) (version >> 8);
        packet[pos++] = (byte) version;
        packet[pos++] = (byte) dcid.length;
        System.arraycopy(dcid, 0, packet, pos, dcid.length);
        pos += dcid.length;
        packet[pos++] = (byte) scid.length;
        System.arraycopy(scid, 0, packet, pos, scid.length);
        pos += scid.length;
        if (packetType == TYPE_INITIAL) {
            int tokenLen = (token != null) ? token.length : 0;
            pos += QuicVarInt.encodeTo(packet, pos, tokenLen);
            if (tokenLen > 0) {
                System.arraycopy(token, 0, packet, pos, tokenLen);
                pos += tokenLen;
            }
        }
        return pos;
    }

    static int protectedLongHeaderSize(int packetType, byte[] dcid, byte[] scid, byte[] token, int pnLength, int payloadLength, int minimumSize) {
        int body = Math.max(4, pnLength + payloadLength) + QuicCrypto.GCM_TAG_LENGTH;
        int size = longHeaderPrefixSize(packetType, dcid, scid, token) + QuicVarInt.encodedLength(body) + body;
        return packetType == TYPE_INITIAL ? Math.max(size, minimumSize) : size;
    }

    private static byte[] buildLongHeaderPacket(int packetType, int wireType, int version, byte[] dcid, byte[] scid, byte[] token, long packetNumber, int pnLength, byte[] payload, byte[] key, byte[] iv, byte[] hp, int minSize) throws Exception {
        return buildLongHeaderPacket(packetType, wireType, version, dcid, scid, token, packetNumber, pnLength, payload, key, iv, hp, QuicCipher.TLS_AES_128_GCM_SHA256, minSize);
    }

    private static byte[] buildLongHeaderPacket(int packetType, int wireType, int version, byte[] dcid, byte[] scid, byte[] token, long packetNumber, int pnLength, byte[] payload, byte[] key, byte[] iv, byte[] hp, QuicCipher cipher, int minSize) throws Exception {
        if (packetType == TYPE_0RTT) {
            payload = padApplicationPayload(payload, pnLength);
        } else if (payload.length < 4 - pnLength) {
            payload = Arrays.copyOf(payload, 4 - pnLength);
        }
        int headerSize = longHeaderPrefixSize(packetType, dcid, scid, token);
        int payloadWithTag = payload.length + QuicCrypto.GCM_TAG_LENGTH;
        int lengthFieldValue = pnLength + payloadWithTag;
        int lengthFieldWidth = QuicVarInt.encodedLength(lengthFieldValue);
        if (packetType == TYPE_INITIAL && headerSize + lengthFieldWidth + lengthFieldValue < minSize) {
            // Reserve the Length field at its padded width before choosing the number of PADDING bytes.
            int remaining = minSize - headerSize;
            lengthFieldWidth = QuicVarInt.encodedLength(remaining - 1);
            int padding = Math.max(0, remaining - lengthFieldWidth - lengthFieldValue);
            payload = Arrays.copyOf(payload, payload.length + padding);
            payloadWithTag += padding;
            lengthFieldValue += padding;
        }
        headerSize += lengthFieldWidth;
        int totalSize = headerSize + pnLength + payloadWithTag;
        byte[] packet = new byte[totalSize];
        int pos = writeLongHeaderPrefix(packet, packetType, wireType, version, dcid, scid, token, pnLength);
        pos += QuicVarInt.encodeTo(packet, pos, lengthFieldValue, lengthFieldWidth);
        int pnOffset = pos;
        writePacketNumber(packet, pos, packetNumber, pnLength);
        pos += pnLength;
        byte[] aad = new byte[pnOffset + pnLength];
        System.arraycopy(packet, 0, aad, 0, aad.length);
        byte[] nonce = QuicCrypto.createNonce(iv, packetNumber);
        byte[] encrypted = QuicCrypto.aeadEncrypt(cipher, key, nonce, payload, aad);
        System.arraycopy(encrypted, 0, packet, pos, encrypted.length);
        QuicCrypto.applyHeaderProtection(packet, pnOffset, pnLength, hp, cipher, true);
        return packet;
    }

    /**
     * Version-aware Long Header packet builder that maps the logical packet type to its wire
     * encoding for the given QUIC version.
     */
    public static byte[] buildLongHeaderPacket(QuicVersion version, int packetType, byte[] dcid, byte[] scid, byte[] token, long packetNumber, byte[] payload, byte[] key, byte[] iv, byte[] hp, int minSize) throws Exception {
        return buildLongHeaderPacket(version, packetType, dcid, scid, token, packetNumber, packetNumberLength(packetNumber), payload, key, iv, hp, QuicCipher.TLS_AES_128_GCM_SHA256, minSize);
    }

    /** Builds an encrypted Long Header packet with the negotiated cipher. */
    public static byte[] buildLongHeaderPacket(QuicVersion version, int packetType, byte[] dcid, byte[] scid, byte[] token, long packetNumber, byte[] payload, byte[] key, byte[] iv, byte[] hp, QuicCipher cipher, int minSize) throws Exception {
        return buildLongHeaderPacket(version, packetType, dcid, scid, token, packetNumber, packetNumberLength(packetNumber), payload, key, iv, hp, cipher, minSize);
    }

    static byte[] buildLongHeaderPacket(QuicVersion version, int packetType, byte[] dcid, byte[] scid, byte[] token, long packetNumber, int pnLength, byte[] payload, byte[] key, byte[] iv, byte[] hp, int minSize) throws Exception {
        return buildLongHeaderPacket(packetType, version.logicalToWireType(packetType), version.getVersion(), dcid, scid, token, packetNumber, pnLength, payload, key, iv, hp, QuicCipher.TLS_AES_128_GCM_SHA256, minSize);
    }

    static byte[] buildLongHeaderPacket(QuicVersion version, int packetType, byte[] dcid, byte[] scid, byte[] token, long packetNumber, int pnLength, byte[] payload, byte[] key, byte[] iv, byte[] hp, QuicCipher cipher, int minSize) throws Exception {
        return buildLongHeaderPacket(packetType, version.logicalToWireType(packetType), version.getVersion(), dcid, scid, token, packetNumber, pnLength, payload, key, iv, hp, cipher, minSize);
    }

    // ── Building Packets ───────────────────────────────────────────────

    /**
     * Builds an encrypted Short Header (1-RTT) packet protected with AEAD.
     */
    public static byte[] buildShortHeaderPacket(byte[] dcid, long packetNumber, byte[] payload, byte[] key, byte[] iv, byte[] hp) throws Exception {
        return buildShortHeaderPacket(dcid, packetNumber, payload, key, iv, hp, 0);
    }

    static byte[] buildShortHeaderPacket(byte[] dcid, long packetNumber, byte[] payload, byte[] key, byte[] iv, byte[] hp, int phase) throws Exception {
        return buildShortHeaderPacket(dcid, packetNumber, packetNumberLength(packetNumber), payload, key, iv, hp, phase);
    }

    static byte[] buildShortHeaderPacket(byte[] dcid, long packetNumber, int pnLength, byte[] payload, byte[] key, byte[] iv, byte[] hp, int phase) throws Exception {
        return buildShortHeaderPacket(dcid, packetNumber, pnLength, payload, key, iv, hp, QuicCipher.TLS_AES_128_GCM_SHA256, phase);
    }

    static byte[] buildShortHeaderPacket(byte[] dcid, long packetNumber, int pnLength, byte[] payload, byte[] key, byte[] iv, byte[] hp, QuicCipher cipher, int phase) throws Exception {
        int headerSize = 1 + dcid.length + pnLength;

        byte[] actualPayload = padApplicationPayload(payload, pnLength);
        int totalSize = headerSize + actualPayload.length + QuicCrypto.GCM_TAG_LENGTH;
        byte[] packet = new byte[totalSize];
        int pos = 0;
        // RFC 9000 §17.4: spin measurement is disabled; choose its wire value independently per packet.
        int spin = ThreadLocalRandom.current().nextInt() & 0x20;
        packet[pos++] = (byte) (0x40 | spin | ((phase & 1) << 2) | (pnLength - 1));
        System.arraycopy(dcid, 0, packet, pos, dcid.length);
        pos += dcid.length;
        int pnOffset = pos;
        writePacketNumber(packet, pos, packetNumber, pnLength);
        pos += pnLength;
        byte[] aad = new byte[headerSize];
        System.arraycopy(packet, 0, aad, 0, headerSize);
        byte[] nonce = QuicCrypto.createNonce(iv, packetNumber);
        byte[] encrypted = QuicCrypto.aeadEncrypt(cipher, key, nonce, actualPayload, aad);
        System.arraycopy(encrypted, 0, packet, pos, encrypted.length);
        QuicCrypto.applyHeaderProtection(packet, pnOffset, pnLength, hp, cipher, false);
        return packet;
    }

    private static byte[] padApplicationPayload(byte[] payload, int pnLength) {
        // RFC 9001 §5.4.2: the 16-byte sample starts four bytes after the PN offset.
        int minimum = 4 - pnLength;
        if (payload.length >= minimum) {
            return payload;
        }
        byte[] padded = new byte[minimum];
        // PADDING must precede a final STREAM or DATAGRAM with implicit length.
        int start = 0;
        if (payload.length > 0 && (payload[0] == QuicFrameType.PING || payload[0] == QuicFrameType.HANDSHAKE_DONE)) {
            padded[0] = payload[0];
            start = 1;
        }
        System.arraycopy(payload, start, padded, minimum - payload.length + start, payload.length - start);
        return padded;
    }

    /** Recovers the full packet number from a truncated value using the largest processed PN (RFC 9000 Appendix A.3). */
    private static long decodePacketNumber(long truncatedPn, int pnLength, long largestPn) {
        long expectedPn = Math.min(largestPn + 1, (1L << 62) - 1);
        long pnWin = 1L << (pnLength * 8);
        long pnHalfWin = pnWin / 2;
        long pnMask = pnWin - 1;
        long candidatePn = (expectedPn & ~pnMask) | truncatedPn;
        if (candidatePn <= expectedPn - pnHalfWin && candidatePn < (1L << 62) - pnWin) {
            return candidatePn + pnWin;
        }
        if (candidatePn > expectedPn + pnHalfWin && candidatePn >= pnWin) {
            return candidatePn - pnWin;
        }

        return candidatePn;
    }

    // ── Packet Number Encoding/Decoding ────────────────────────────────

    /** Returns the minimum number of bytes needed to encode the given packet number, in the range 1 to 4. */
    static int packetNumberLength(long pn) {
        if (pn <= 0xFF) {
            return 1;
        }
        if (pn <= 0xFFFF) {
            return 2;
        }
        if (pn <= 0xFFFFFF) {
            return 3;
        }

        return 4;
    }

    /** Encodes the packet number as a big-endian byte array of the specified length. */
    private static void writePacketNumber(byte[] packet, int offset, long pn, int length) {
        for (int i = length - 1; i >= 0; i--) {
            packet[offset + i] = (byte) pn;
            pn >>= 8;
        }

    }

    /** Builds a CRYPTO frame according to RFC 9000 §19.6, laid out as type + offset + length + data. */
    /** Builds a raw unencrypted Long Header packet for non-SSL mode. */
    public static byte[] buildRawLongHeaderPacket(int packetType, int version, byte[] dcid, byte[] scid, byte[] token, long packetNumber, byte[] payload) {
        QuicVersion definition = QuicVersion.fromVersion(version);
        int wireType = definition != null ? definition.logicalToWireType(packetType) : packetType;
        return buildRawLongHeaderPacket(packetType, wireType, version, dcid, scid, token, packetNumber, payload);
    }

    private static byte[] buildRawLongHeaderPacket(int packetType, int wireType, int version, byte[] dcid, byte[] scid, byte[] token, long packetNumber, byte[] payload) {
        int pnLength = packetNumberLength(packetNumber);
        int headerSize = longHeaderPrefixSize(packetType, dcid, scid, token);
        int lengthFieldValue = pnLength + payload.length;
        headerSize += QuicVarInt.encodedLength(lengthFieldValue);
        int totalSize = headerSize + pnLength + payload.length;
        byte[] packet = new byte[totalSize];
        int pos = writeLongHeaderPrefix(packet, packetType, wireType, version, dcid, scid, token, pnLength);
        pos += QuicVarInt.encodeTo(packet, pos, lengthFieldValue);
        writePacketNumber(packet, pos, packetNumber, pnLength);
        pos += pnLength;
        System.arraycopy(payload, 0, packet, pos, payload.length);
        return packet;
    }

    /** Maps the logical packet type to its wire encoding for the specified QUIC version and builds a raw Long Header packet. */
    public static byte[] buildRawLongHeaderPacket(QuicVersion version, int packetType, byte[] dcid, byte[] scid, byte[] token, long packetNumber, byte[] payload) {
        return buildRawLongHeaderPacket(packetType, version.logicalToWireType(packetType), version.getVersion(), dcid, scid, token, packetNumber, payload);
    }

    // ── Raw (non-TLS) Short Header ─────────────────────────────────────

    /**
     * Parses a raw unencrypted Short Header packet for non-TLS mode.
     * Both server and client use this path when {@code sslEnabled=false}.
     * Returns {@code null} if the data is too short.
     */
    public static ParsedPacket parseRawShortHeader(byte[] data, int dcidLen) {
        if (data.length < 1 + dcidLen + 1) {
            return null;
        }

        ParsedPacket pkt = new ParsedPacket();
        pkt.packetType = TYPE_1RTT;
        int pos = 0;
        int firstByte = data[pos++] & 0xFF;
        int pnLength = (firstByte & 0x03) + 1;
        pkt.dcid = new byte[dcidLen];
        System.arraycopy(data, pos, pkt.dcid, 0, dcidLen);
        pos += dcidLen;
        if (pos + pnLength > data.length) {
            return null;
        }

        long pn = 0;
        for (int i = 0; i < pnLength; i++) {
            pn = (pn << 8) | (data[pos++] & 0xFF);
        }
        pkt.packetNumber = pn;
        pkt.pnLength = pnLength;
        int payloadLen = data.length - pos;
        if (payloadLen > 0) {
            pkt.payload = new byte[payloadLen];
            System.arraycopy(data, pos, pkt.payload, 0, payloadLen);
        } else {
            pkt.payload = new byte[0];
        }
        return pkt;
    }

    /** Parses a raw unencrypted Long Header packet for non-SSL mode. */
    public static ParsedPacket parseRawLongHeaderPacket(byte[] data, int offset, int length) {
        ParsedPacket pkt = parseLongHeader(data, offset, length);
        return pkt != null && decodeRawLongPayload(data, offset, pkt) ? pkt : null;
    }

    static boolean decodeRawLongPayload(byte[] data, int offset, ParsedPacket pkt) {
        if (pkt.packetType < 0 || pkt.packetType == TYPE_RETRY) {
            return false;
        }
        int pnOffset = pkt.headerLength;
        pkt.pnLength = (data[offset] & 0x03) + 1;
        if (pkt.payloadLength < pkt.pnLength) {
            return false;
        }
        long truncatedPn = 0;
        for (int i = 0; i < pkt.pnLength; i++) {
            truncatedPn = (truncatedPn << 8) | (data[pnOffset + i] & 0xFF);
        }
        pkt.packetNumber = truncatedPn;
        int dataStart = pnOffset + pkt.pnLength;
        pkt.payload = Arrays.copyOfRange(data, dataStart, pnOffset + pkt.payloadLength);
        return true;
    }

    /** RFC 9000 §9.1. Only these four frame types may precede the first non-probing frame. */
    static boolean containsNonProbingFrame(byte[] payload) throws QuicException {
        int offset = 0;
        long frameType = 0;
        try {
            while (offset < payload.length) {
                if (payload[offset] == 0) {
                    offset++;
                    continue;
                }
                frameType = 0;
                long[] type = QuicVarInt.decode(payload, offset);
                frameType = type[0];
                offset += (int) type[1];
                if (frameType == QuicFrameType.PADDING) {
                    continue;
                }
                if (frameType == QuicFrameType.NEW_CONNECTION_ID) {
                    offset += (int) QuicVarInt.decode(payload, offset)[1];
                    offset += (int) QuicVarInt.decode(payload, offset)[1];
                    int length = payload[offset++] & 255;
                    if (length == 0 || length > 20 || payload.length - offset < length + 16) {
                        throw new IllegalArgumentException();
                    }
                    offset += length + 16;
                } else if (frameType == QuicFrameType.PATH_CHALLENGE || frameType == QuicFrameType.PATH_RESPONSE) {
                    if (payload.length - offset < 8) {
                        throw new IllegalArgumentException();
                    }
                    offset += 8;
                } else {
                    return true;
                }
            }
            return false;
        } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
            throw new QuicException(frameType, QuicErrorCode.FRAME_ENCODING_ERROR, "Invalid probing frame", e);
        }
    }

    public static class ParsedPacket {
        boolean discardLongHeader;
        long    receivedAt;
        public int    packetType;
        public int    version;
        public byte[] dcid;
        public byte[] scid;
        public byte[] token;
        public long   packetNumber;
        public int    pnLength;
        public byte[] payload;
        public byte[] headerBytes;
        public int    headerLength;
        public int    payloadLength;
    }
}
