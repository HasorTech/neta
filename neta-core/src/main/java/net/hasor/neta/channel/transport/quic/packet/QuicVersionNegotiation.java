/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.packet;
import java.util.Arrays;

/** Wire encoding for QUIC Version Negotiation (RFC 9000 §17.2.1). */
public final class QuicVersionNegotiation {
    private QuicVersionNegotiation() {
    }

    /**
     * Builds a Version Negotiation packet (RFC 9000 §17.2.1).
     */
    public static byte[] encode(byte[] clientDcid, byte[] clientScid, int[] supportedVersions) {
        int vnDcidLen = clientScid != null ? clientScid.length : 0;
        int vnScidLen = clientDcid != null ? clientDcid.length : 0;
        int packetLen = 1 + 4 + 1 + vnDcidLen + 1 + vnScidLen + (supportedVersions.length * 4);
        byte[] packet = new byte[packetLen];
        int pos = 0;

        // RFC 9000 §17.2.1 recommends setting 0x40 for protocol multiplexing.
        packet[pos++] = (byte) 0xc0;

        // Version: 0x00000000, used to identify this as a Version Negotiation packet.
        packet[pos++] = 0x00;
        packet[pos++] = 0x00;
        packet[pos++] = 0x00;
        packet[pos++] = 0x00;

        // DCID Length + DCID, set to the SCID from the received packet and echoed verbatim.
        packet[pos++] = (byte) vnDcidLen;
        if (vnDcidLen > 0) {
            System.arraycopy(clientScid, 0, packet, pos, vnDcidLen);
            pos += vnDcidLen;
        }

        // SCID Length + SCID, set to the DCID from the received packet and echoed verbatim.
        packet[pos++] = (byte) vnScidLen;
        if (vnScidLen > 0) {
            System.arraycopy(clientDcid, 0, packet, pos, vnScidLen);
            pos += vnScidLen;
        }

        // Supported version list, 4 bytes per entry in big-endian order.
        for (int version : supportedVersions) {
            packet[pos++] = (byte) (version >> 24);
            packet[pos++] = (byte) (version >> 16);
            packet[pos++] = (byte) (version >> 8);
            packet[pos++] = (byte) version;
        }

        return packet;
    }

    /**
     * Returns {@code true} when the raw packet is a Version Negotiation packet, meaning it is a
     * Long Header packet as defined by RFC 9000 §17.2.1 and its version field equals {@code 0x00000000}.
     */
    public static boolean matchesHeader(byte[] data) {
        if (data == null || data.length < 5) {
            return false;
        }
        if ((data[0] & 0x80) == 0) {
            return false; // A Short Header packet cannot be a Version Negotiation packet.
        }

        return data[1] == 0 && data[2] == 0 && data[3] == 0 && data[4] == 0;
    }

    /**
     * Parses the Supported Versions list from a Version Negotiation packet, see RFC 9000 §17.2.1.
     * The returned value preserves the server-declared order of 32-bit version numbers; returns
     * an empty array when the list is empty, or {@code null} on parse failure.
     */
    public static int[] readVersions(byte[] data) {
        if (data == null || data.length < 7 || !matchesHeader(data)) {
            return null;
        }

        int pos = 5; // Skip the first byte and the 4-byte version.
        int dcidLen = data[pos++] & 0xFF;
        if (pos + dcidLen > data.length) {
            return null;
        }

        pos += dcidLen;
        if (pos >= data.length) {
            return null;
        }

        int scidLen = data[pos++] & 0xFF;
        if (pos + scidLen > data.length) {
            return null;
        }

        pos += scidLen;
        int remaining = data.length - pos;
        if (remaining < 0 || remaining % 4 != 0) {
            return null;
        }

        int count = remaining / 4;
        int[] versions = new int[count];

        for (int i = 0; i < count; i++) {
            versions[i] = ((data[pos] & 0xFF) << 24) | ((data[pos + 1] & 0xFF) << 16) | ((data[pos + 2] & 0xFF) << 8) | (data[pos + 3] & 0xFF);
            pos += 4;
        }

        return versions;
    }

    public static boolean matchesConnectionIds(byte[] data, byte[] localCid, byte[] originalDcid) {
        if (data == null || data.length < 7 || !matchesHeader(data)) {
            return false;
        }

        int dcidLength = data[5] & 0xff;
        int scidOffset = 6 + dcidLength;
        if (scidOffset >= data.length || !Arrays.equals(data, 6, scidOffset, localCid, 0, localCid.length)) {
            return false;
        }

        int scidLength = data[scidOffset++] & 0xff;
        return scidLength <= data.length - scidOffset && Arrays.equals(data, scidOffset, scidOffset + scidLength, originalDcid, 0, originalDcid.length);
    }
}
