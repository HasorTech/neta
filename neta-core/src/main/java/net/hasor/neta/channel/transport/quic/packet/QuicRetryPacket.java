/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.packet;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;

/** Wire encoding and decoded fields for a v1 or v2 Retry packet. */
public final class QuicRetryPacket {
    private static final int    LOGICAL_TYPE = 3;
    private final        int    version;
    private final        byte[] dcid;
    private final        byte[] scid;
    private final        byte[] retryToken;

    private QuicRetryPacket(int version, byte[] dcid, byte[] scid, byte[] retryToken) {
        this.version = version;
        this.dcid = dcid;
        this.scid = scid;
        this.retryToken = retryToken;
    }

    public int getVersion() {
        return this.version;
    }

    public byte[] getDcid() {
        return this.dcid;
    }

    public byte[] getScid() {
        return this.scid;
    }

    public byte[] getRetryToken() {
        return this.retryToken;
    }

    public static byte[] encode(QuicVersion version, byte[] clientDcid, byte[] clientScid, byte[] newServerCid, byte[] retryToken) throws Exception {
        // Build the Retry packet (RFC 9000 §17.2.5).
        // The version determines Retry's wire packet type and integrity key.
        int versionInt = version.getVersion();

        int packetLen = 1 + 4 + 1 + (clientScid != null ? clientScid.length : 0) + 1 + newServerCid.length + retryToken.length + 16;
        byte[] packet = new byte[packetLen];
        int pos = 0;

        // Long header, fixed bit and the version-specific Retry type; unused bits are zero.
        packet[pos++] = (byte) (0xc0 | version.logicalToWireType(LOGICAL_TYPE) << 4);

        // Version (4 bytes).
        packet[pos++] = (byte) (versionInt >> 24);
        packet[pos++] = (byte) (versionInt >> 16);
        packet[pos++] = (byte) (versionInt >> 8);
        packet[pos++] = (byte) versionInt;

        // DCID Length + DCID (set to the client's SCID).
        int dcidLen = clientScid != null ? clientScid.length : 0;
        packet[pos++] = (byte) dcidLen;
        if (dcidLen > 0) {
            System.arraycopy(clientScid, 0, packet, pos, dcidLen);
            pos += dcidLen;
        }

        // SCID Length + SCID (our new CID).
        packet[pos++] = (byte) newServerCid.length;
        System.arraycopy(newServerCid, 0, packet, pos, newServerCid.length);
        pos += newServerCid.length;

        // Retry token.
        System.arraycopy(retryToken, 0, packet, pos, retryToken.length);
        pos += retryToken.length;

        // Retry Integrity Tag (RFC 9001 §5.8, RFC 9369 §3.3.3 for v2).
        // The tag is AEAD_AES_128_GCM over the Retry Pseudo-Packet with a fixed per-version key
        // and nonce. Without this, standards-compliant QUIC clients drop the Retry silently.
        byte[] integrityTag = QuicCrypto.computeRetryIntegrityTag(clientDcid, Arrays.copyOf(packet, pos), version);
        System.arraycopy(integrityTag, 0, packet, pos, integrityTag.length);
        return packet;
    }

    /**
     * Returns {@code true} when {@code data} starts with a QUIC Retry packet (long header form,
     * type Retry mapped per the given version). A Retry packet has no Length/Packet-Number field
     * and therefore requires a dedicated parser.
     */
    public static boolean matchesHeader(byte[] data) {
        if (data == null || data.length < 7) {
            return false;
        }
        if ((data[0] & 0x80) == 0 || (data[0] & 0x40) == 0) {
            return false; // not a long header with Fixed Bit set
        }

        int version = ((data[1] & 0xFF) << 24) | ((data[2] & 0xFF) << 16) | ((data[3] & 0xFF) << 8) | (data[4] & 0xFF);
        if (version == 0) {
            return false; // Version Negotiation
        }

        QuicVersion ver = QuicVersion.fromVersion(version);
        if (ver == null) {
            return false;
        }

        int wireType = (data[0] & 0x30) >> 4;
        return ver.wireToLogicalType(wireType) == LOGICAL_TYPE;
    }

    /**
     * Parses a Retry packet (RFC 9000 §17.2.5). The trailing 16 bytes are the Retry Integrity Tag
     * (RFC 9001 §5.8); everything between the header and the tag is the Retry Token. Returns
     * {@code null} when the buffer does not contain a well-formed Retry packet.
     */
    public static QuicRetryPacket decode(byte[] data, int offset, int length) {
        if (data == null || length < 1 + 4 + 1 + 1 + 16 || offset < 0 || offset > data.length - length) {
            return null;
        }

        int pos = offset;
        byte firstByte = data[pos++];
        if ((firstByte & 0x80) == 0 || (firstByte & 0x40) == 0) {
            return null;
        }

        int version = ((data[pos] & 0xFF) << 24) | ((data[pos + 1] & 0xFF) << 16) | ((data[pos + 2] & 0xFF) << 8) | (data[pos + 3] & 0xFF);
        pos += 4;
        QuicVersion ver = QuicVersion.fromVersion(version);
        if (ver == null) {
            return null;
        }

        int wireType = (firstByte & 0x30) >> 4;
        if (ver.wireToLogicalType(wireType) != LOGICAL_TYPE) {
            return null;
        }

        int end = offset + length;
        int dcidLen = data[pos++] & 0xFF;
        if (dcidLen > 20 || dcidLen >= end - pos) {
            return null;
        }

        byte[] dcid = new byte[dcidLen];
        System.arraycopy(data, pos, dcid, 0, dcidLen);
        pos += dcidLen;
        int scidLen = data[pos++] & 0xFF;
        if (scidLen > 20 || scidLen > end - pos) {
            return null;
        }

        byte[] scid = new byte[scidLen];
        System.arraycopy(data, pos, scid, 0, scidLen);
        pos += scidLen;
        int tagOffset = end - 16;
        if (tagOffset < pos) {
            return null;
        }

        int tokenLen = tagOffset - pos;
        byte[] token = new byte[tokenLen];
        System.arraycopy(data, pos, token, 0, tokenLen);
        return new QuicRetryPacket(version, dcid, scid, token);
    }
}
