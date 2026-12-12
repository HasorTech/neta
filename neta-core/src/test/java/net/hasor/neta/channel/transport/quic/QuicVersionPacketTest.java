/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.nio.ByteBuffer;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.crypto.QuicCipher;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.packet.QuicVersionNegotiation;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class QuicVersionPacketTest {
    private static byte[] hex(String value) {
        return QuicCrypto.hexToBytes(value);
    }

    @Test
    public void decryptsRfc9001AppendixA5ChaChaPacket() throws Exception {
        byte[] packet = hex("4cfe4189655e5cd55c41f69080575d7999c25a5bfb");
        byte[] secret = hex("9ac312a7f877468ebe69422748ad00a15443f18203a07d6060f688f30f21632b");
        QuicCipher cipher = QuicCipher.TLS_CHACHA20_POLY1305_SHA256;
        byte[][] keys = QuicCrypto.derivePacketKeys(secret, QuicVersion.V1, cipher);
        var parsed = QuicPacket.decryptShortHeaderPacket(packet, 0, packet.length, 0, keys[0], keys[1], keys[2], cipher, 654360563);

        assertNotNull(parsed);
        assertEquals(654360564, parsed.packetNumber);
        assertArrayEquals(new byte[] { QuicFrameType.PING }, parsed.payload);
    }

    @Test
    public void privateHandshakeReadsItsOwnPacketInACoalescedDatagram() {
        byte[] cid = { 1, 2, 3 };
        byte[] initial = QuicPacket.buildRawLongHeaderPacket(QuicVersion.V1, QuicPacket.TYPE_INITIAL, cid, cid, null, 1, new byte[] { 5 });
        byte[] payload = { 6, 7 };
        byte[] handshake = QuicPacket.buildRawLongHeaderPacket(QuicVersion.V1, QuicPacket.TYPE_HANDSHAKE, cid, cid, null, 256, payload);
        byte[] datagram = Arrays.copyOf(initial, initial.length + handshake.length);
        System.arraycopy(handshake, 0, datagram, initial.length, handshake.length);
        var parsed = QuicPacket.parseLongHeaderInDatagram(datagram, initial.length, handshake.length);
        assertTrue(QuicPacket.decodeRawLongPayload(datagram, initial.length, parsed));
        assertEquals(256, parsed.packetNumber);
        assertArrayEquals(payload, parsed.payload);
    }

    @Test
    public void versionNegotiationIgnoresAllUnusedBits() {
        byte[] dcid = { 1, 2, 3 }, scid = { 4, 5 };
        int[] versions = { QuicVersion.VERSION_2, QuicVersion.VERSION_1 };
        byte[] packet = QuicVersionNegotiation.encode(dcid, scid, versions);
        assertEquals(0xc0, packet[0] & 0xc0);
        for (int unused = 0; unused <= 127; unused++) {
            packet[0] = (byte) (0x80 | unused);
            assertTrue(QuicVersionNegotiation.matchesConnectionIds(packet, scid, dcid));
            assertFalse(QuicVersionNegotiation.matchesConnectionIds(packet, dcid, scid));
            assertArrayEquals(versions, QuicVersionNegotiation.readVersions(packet));
        }
    }

    @Test
    public void streamTypeUsesOnlyTheEightAssignedValues() {
        for (int flags = 0; flags < 8; flags++) {
            int type = QuicFrameType.STREAM_BASE | flags;
            assertTrue(QuicFrameType.isStream(type));
            assertFalse(QuicFrameType.isStream(0x100 | type));
        }
    }

    @Test
    public void appendixA1VarIntsConsumeExactlyTheirWireWidth() {
        String[] examples = { "25", "4025", "7bbd", "9d7f3e7d", "c2197c5eff14e88c" };
        long[] values = { 37, 37, 15293, 494878333, 151288809941952652L };
        for (int i = 0; i < examples.length; i++) {
            byte[] wire = hex(examples[i]);
            assertArrayEquals(new long[] { values[i], wire.length }, QuicVarInt.decode(wire, 0));
            for (int length = 0; length < wire.length; length++) {
                byte[] truncated = Arrays.copyOf(wire, length);
                assertThrows(QuicVarInt.Truncated.class, () -> QuicVarInt.decode(truncated, 0));
            }
        }
    }

    @Test
    public void varIntWritesAreBoundedAndAtomic() {
        byte[] dst = new byte[10];
        Arrays.fill(dst, (byte) 0x55);
        byte[] before = dst.clone();
        for (long value : new long[] { -1, 1L << 62 }) {
            assertThrows(IllegalArgumentException.class, () -> QuicVarInt.encodeTo(dst, 2, value));
        }
        for (int offset : new int[] { -1, 3, Integer.MAX_VALUE }) {
            assertThrows(IndexOutOfBoundsException.class, () -> QuicVarInt.encodeTo(dst, offset, (1L << 62) - 1));
        }
        assertThrows(IllegalArgumentException.class, () -> QuicVarInt.encodeTo(dst, 0, 64, 1));
        assertArrayEquals(before, dst);
        for (int width : new int[] { 1, 2, 4, 8 }) {
            assertEquals(width, QuicVarInt.encodeTo(dst, 2, 63, width));
            assertArrayEquals(new long[] { 63, width }, QuicVarInt.decode(dst, 2));
        }
        assertEquals(8, QuicVarInt.encodeTo(dst, 2, (1L << 62) - 1));
        assertArrayEquals(new long[] { (1L << 62) - 1, 8 }, QuicVarInt.decode(dst, 2));
        assertEquals(0x55, dst[1]);
        assertThrows(IllegalArgumentException.class, () -> QuicVarInt.decode(dst, -1));
        assertThrows(IllegalArgumentException.class, () -> QuicVarInt.decode(dst, 9));
    }

    @Test
    public void protectedHeadersRequireFixedBitAtNonzeroOffset() throws Exception {
        byte[] cid = new byte[8];
        byte[] key = new byte[16], iv = new byte[12], hp = new byte[16];
        for (QuicVersion version : new QuicVersion[] { QuicVersion.V1, QuicVersion.V2 }) {
            byte[] wire = QuicPacket.buildLongHeaderPacket(version, QuicPacket.TYPE_HANDSHAKE, cid, cid, null, 1, new byte[] { QuicFrameType.PING }, key, iv, hp, 0);
            byte[] buffer = new byte[3 + wire.length];
            System.arraycopy(wire, 0, buffer, 3, wire.length);
            assertNotNull(QuicPacket.parseLongHeader(buffer, 3, wire.length));
            buffer[3] &= ~0x40;
            assertNull(QuicPacket.parseLongHeader(buffer, 3, wire.length));
        }
        byte[] shortHeader = new byte[64];
        shortHeader[3] = 0x40;
        assertNotNull(QuicPacket.unprotectShortHeader(shortHeader, 3, 61, cid.length, hp, 0));
        shortHeader[3] = 0;
        assertNull(QuicPacket.unprotectShortHeader(shortHeader, 3, 61, cid.length, hp, 0));
    }

    @Test
    public void knownVersionCidLimitPreservesPacketBoundary() {
        for (QuicVersion version : new QuicVersion[] { QuicVersion.V1, QuicVersion.V2 }) {
            int type = version.logicalToWireType(QuicPacket.TYPE_HANDSHAKE);
            for (int dcidLength : new int[] { 20, 21, 255 }) {
                for (int scidLength : new int[] { 20, 21, 255 }) {
                    ByteBuffer wire = ByteBuffer.allocate(16 + dcidLength + scidLength);
                    wire.position(2);
                    wire.put((byte) (0xc0 | type << 4)).putInt(version.getVersion());
                    wire.put((byte) dcidLength).put(new byte[dcidLength]);
                    wire.put((byte) scidLength).put(new byte[scidLength]);
                    wire.put((byte) 1).put((byte) 0);
                    int end = wire.position();
                    QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeaderInDatagram(wire.array(), 2, wire.capacity() - 2);
                    assertNotNull(parsed);
                    assertEquals(end, parsed.headerLength + parsed.payloadLength);
                    boolean discard = dcidLength > 20 || scidLength > 20;
                    assertEquals(discard, parsed.discardLongHeader);
                    assertEquals(discard, QuicPacket.parseLongHeader(wire.array(), 2, end - 2) == null);
                    assertNull(QuicPacket.parseLongHeaderInDatagram(wire.array(), 2, end - 3));
                }
            }
        }
    }

    @Test
    public void unknownVersionUsesOnlyInvariantFields() {
        byte[] dcid = new byte[255], scid = new byte[21];
        Arrays.fill(dcid, (byte) 3);
        Arrays.fill(scid, (byte) 5);
        java.nio.ByteBuffer packet = java.nio.ByteBuffer.allocate(5 + 7 + dcid.length + scid.length + 3);
        packet.position(5);
        packet.put((byte) 0x81).putInt(0x1a2a3a4a).put((byte) dcid.length).put(dcid).put((byte) scid.length).put(scid);
        packet.put(new byte[] { 11, 12, 13 });
        int size = packet.position() - 5;
        QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(packet.array(), 5, size);
        assertNotNull(parsed);
        assertArrayEquals(dcid, parsed.dcid);
        assertArrayEquals(scid, parsed.scid);
        assertEquals(3, parsed.payloadLength);
        assertEquals(packet.position(), parsed.headerLength + parsed.payloadLength);
        assertNull(QuicPacket.parseLongHeader(packet.array(), 5, size - 4));
        for (QuicVersion version : new QuicVersion[] { QuicVersion.V1, QuicVersion.V2 }) {
            packet.putInt(6, version.getVersion());
            assertNull(QuicPacket.parseLongHeader(packet.array(), 5, size));
        }
    }

    @Test
    public void v2InitialKeysMatchRfc9369AppendixA1() throws Exception {
        byte[][] secrets = QuicCrypto.deriveInitialSecrets(hex("8394c8f03e515708"), QuicVersion.V2);
        assertArrayEquals(hex("14ec9d6eb9fd7af83bf5a668bc17a7e283766aade7ecd0891f70f9ff7f4bf47b"), secrets[0]);
        assertArrayEquals(hex("0263db1782731bf4588e7e4d93b7463907cb8cd8200b5da55a8bd488eafc37c1"), secrets[1]);
        byte[][] client = QuicCrypto.derivePacketKeys(secrets[0], QuicVersion.V2);
        assertArrayEquals(hex("8b1a0bc121284290a29e0971b5cd045d"), client[0]);
        assertArrayEquals(hex("91f73e2351d8fa91660e909f"), client[1]);
        assertArrayEquals(hex("45b95e15235d6f45a6b19cbcb0294ba9"), client[2]);
        byte[][] server = QuicCrypto.derivePacketKeys(secrets[1], QuicVersion.V2);
        assertArrayEquals(hex("82db637861d55e1d011f19ea71d5d2a7"), server[0]);
        assertArrayEquals(hex("dd13c276499c0249d3310652"), server[1]);
        assertArrayEquals(hex("edf6d05c83121201b436e16877593c3a"), server[2]);
    }

    @Test
    public void v2ServerInitialMatchesRfc9369AppendixA3() throws Exception {
        byte[] wire = hex("dc6b3343cf0008f067a5502a4262b5004075d92faaf16f05d8a4398c47089698" + "baeea26b91eb761d9b89237bbf87263017915358230035f7fd3945d88965cf17" + "f9af6e16886c61bfc703106fbaf3cb4cfa52382dd16a393e42757507698075b2" + "c984c707f0a0812d8cd5a6881eaf21ceda98f4bd23f6fe1a3e2c43edd9ce7ca8" + "4bed8521e2e140");
        byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(hex("8394c8f03e515708"), QuicVersion.V2)[1], QuicVersion.V2);
        QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(wire, 0, wire.length);
        assertNotNull(parsed);
        assertEquals(QuicPacket.TYPE_INITIAL, parsed.packetType);
        assertTrue(QuicPacket.decryptLongHeaderPacket(wire.clone(), 0, parsed, keys[0], keys[1], keys[2], 0));
        assertEquals(1, parsed.packetNumber);
        byte[] payload = hex("02000000000600405a020000560303eefce7f7b37ba1d1632e96677825ddf739" + "88cfc79825df566dc5430b9a045a1200130100002e00330024001d00209d3c94" + "0d89690b84d08a60993c144eca684d1081287c834d5311bcf32bb9da1a002b00" + "020304");
        assertArrayEquals(payload, parsed.payload);
        byte[] encoded = QuicPacket.buildLongHeaderPacket(QuicVersion.V2, QuicPacket.TYPE_INITIAL, new byte[0], hex("f067a5502a4262b5"), null, 1, 2, payload, keys[0], keys[1], keys[2], 0);
        assertArrayEquals(wire, encoded);
    }

    @Test
    public void v2RetryMatchesRfc9369AppendixA4() throws Exception {
        byte[] odcid = hex("8394c8f03e515708");
        byte[] wire = hex("cf6b3343cf0008f067a5502a4262b5746f6b656ec8646ce8bfe33952d955543665dcc7b6");
        assertTrue(QuicCrypto.verifyRetryIntegrityTag(odcid, wire, QuicVersion.V2));
        assertFalse(QuicCrypto.verifyRetryIntegrityTag(odcid, wire, QuicVersion.V1));
    }

    @Test
    public void v2EncryptedInitialRetainsTokenAndPadding() throws Exception {
        byte[] dcid = hex("8394c8f03e515708");
        byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(dcid, QuicVersion.V2)[0], QuicVersion.V2);
        byte[] token = hex("01020304");
        byte[] payload = QuicControlFrames.buildCryptoFrame(0, new byte[100]);
        byte[] wire = QuicPacket.buildLongHeaderPacket(QuicVersion.V2, QuicPacket.TYPE_INITIAL, dcid, new byte[8], token, 1, payload, keys[0], keys[1], keys[2], 1200);
        assertTrue(wire.length >= 1200);
        assertEquals(1, (wire[0] & 0x30) >>> 4);
        QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(wire, 0, wire.length);
        assertNotNull(parsed);
        assertArrayEquals(token, parsed.token);
        assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, parsed, keys[0], keys[1], keys[2], 0));
        assertArrayEquals(payload, Arrays.copyOf(parsed.payload, payload.length));
    }

    @Test
    public void privateRawV2InitialUsesInitialLayout() {
        byte[] wire = QuicPacket.buildRawLongHeaderPacket(QuicVersion.V2, QuicPacket.TYPE_INITIAL, new byte[] { 1 }, new byte[] { 2 }, new byte[] { 3 }, 4, new byte[] { 5 });
        assertArrayEquals(hex("d06b3343cf010101020103020405"), wire);
        assertArrayEquals(wire, QuicPacket.buildRawLongHeaderPacket(QuicPacket.TYPE_INITIAL, QuicVersion.VERSION_2, new byte[] { 1 }, new byte[] { 2 }, new byte[] { 3 }, 4, new byte[] { 5 }));
    }

    @Test
    public void numericVersionOverloadAlsoUsesLogicalPacketType() throws Exception {
        byte[][] keys = QuicCrypto.derivePacketKeys(new byte[32], QuicVersion.V2);
        for (int type : new int[] { QuicPacket.TYPE_INITIAL, QuicPacket.TYPE_0RTT, QuicPacket.TYPE_HANDSHAKE }) {
            byte[] expected = QuicPacket.buildLongHeaderPacket(QuicVersion.V2, type, new byte[8], new byte[8], new byte[] { 7 }, 0, new byte[] { 1 }, keys[0], keys[1], keys[2], 1200);
            assertArrayEquals(expected, QuicPacket.buildLongHeaderPacket(type, QuicVersion.VERSION_2, new byte[8], new byte[8], new byte[] { 7 }, 0, new byte[] { 1 }, keys[0], keys[1], keys[2], 1200));
        }
    }

    @Test
    public void minimalV1HandshakeHasEnoughHeaderProtectionSample() throws Exception {
        minimalHandshake(QuicVersion.V1);
    }

    @Test
    public void minimalV2HandshakeHasEnoughHeaderProtectionSample() throws Exception {
        minimalHandshake(QuicVersion.V2);
    }

    private void minimalHandshake(QuicVersion version) throws Exception {
        byte[][] keys = QuicCrypto.derivePacketKeys(new byte[32], version);
        byte[] wire = QuicPacket.buildLongHeaderPacket(version, QuicPacket.TYPE_HANDSHAKE, new byte[8], new byte[8], null, 0, new byte[] { 1 }, keys[0], keys[1], keys[2], 0);
        QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(wire, 0, wire.length);
        assertNotNull(parsed);
        assertEquals(QuicPacket.TYPE_HANDSHAKE, parsed.packetType);
        assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, parsed, keys[0], keys[1], keys[2], 0));
        assertArrayEquals(new byte[] { 1, 0, 0 }, parsed.payload);
    }
}
