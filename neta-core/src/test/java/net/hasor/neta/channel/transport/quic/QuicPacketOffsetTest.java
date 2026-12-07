/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class QuicPacketOffsetTest {
    private static final byte[] CID     = { 1, 2, 3, 4, 5, 6, 7, 8 };
    private static final byte[] KEY     = new byte[16];
    private static final byte[] IV      = new byte[12];
    private static final byte[] PAYLOAD = QuicControlFrames.buildCryptoFrame(0, new byte[32]);

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void headerProtectionPaddingPreservesImplicitDataLength(boolean early) throws Exception {
        byte[][] frames = { { 0x30 }, { 0x30, 0x55 }, { 0x08, 0 }, { 0x09, 0 }, { 1, 0x30 } };
        for (int width = 1; width <= 4; width++) {
            for (byte[] frame : frames) {
                QuicPacket.ParsedPacket decoded;
                if (early) {
                    byte[] wire = QuicPacket.buildLongHeaderPacket(QuicVersion.V1, QuicPacket.TYPE_0RTT, CID, CID, null, 0, width, frame, KEY, IV, KEY, 0);
                    decoded = QuicPacket.parseLongHeader(wire, 0, wire.length);
                    assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, decoded, KEY, IV, KEY, -1));
                } else {
                    byte[] wire = QuicPacket.buildShortHeaderPacket(CID, 0, width, frame, KEY, IV, KEY, 0);
                    decoded = QuicPacket.decryptShortHeaderPacket(wire, 0, wire.length, CID.length, KEY, IV, KEY, -1);
                    assertNotNull(decoded);
                }
                int start = 0;
                while (decoded.payload[start] == 0) {
                    start++;
                }
                if (frame[0] == QuicFrameType.PING) {
                    assertEquals(QuicFrameType.PING, decoded.payload[start++]);
                    while (decoded.payload[start] == 0) {
                        start++;
                    }
                    assertArrayEquals(new byte[] { 0x30 }, Arrays.copyOfRange(decoded.payload, start, decoded.payload.length));
                } else {
                    assertArrayEquals(frame, Arrays.copyOfRange(decoded.payload, start, decoded.payload.length));
                }
            }
        }
    }

    @Test
    public void disabledSpinUsesBothValuesAndAuthenticatesThem() throws Exception {
        int observed = 0;
        for (int number = 0; number < 128; number++) {
            byte[] wire = QuicPacket.buildShortHeaderPacket(CID, number, PAYLOAD, KEY, IV, KEY);
            observed |= 1 << ((wire[0] >>> 5) & 1);
            byte[] altered = wire.clone();
            altered[0] ^= 0x20;
            assertNull(QuicPacket.decryptShortHeaderPacket(altered, 0, altered.length, CID.length, KEY, IV, KEY, number - 1));
            QuicPacket.ParsedPacket packet = QuicPacket.decryptShortHeaderPacket(wire, 0, wire.length, CID.length, KEY, IV, KEY, number - 1);
            assertNotNull(packet);
            assertArrayEquals(PAYLOAD, packet.payload);
        }
        assertEquals(3, observed);
    }

    @Test
    public void reconstructsReorderedNumbersAtLastEncodingWindow() throws Exception {
        long limit = 1L << 62;
        for (int width = 1; width <= 4; width++) {
            long window = 1L << (width * 8);
            long older = limit - window;
            long largest = limit - window / 2 - 1;
            // At the upper limit, advancing a whole window would leave the packet number space.
            assertProtectedNumber(older, width, largest);
            // Exactly one window earlier the same tie must advance to the newer candidate.
            assertProtectedNumber(older, width, largest - window);
            assertProtectedNumber(limit - 2, width, limit - 1);
        }
    }

    private void assertProtectedNumber(long number, int width, long largest) throws Exception {
        byte[] shortWire = QuicPacket.buildShortHeaderPacket(CID, number, width, PAYLOAD, KEY, IV, KEY, 0);
        QuicPacket.ParsedPacket shortPacket = QuicPacket.decryptShortHeaderPacket(shortWire, 0, shortWire.length, CID.length, KEY, IV, KEY, largest);
        assertNotNull(shortPacket);
        assertEquals(number, shortPacket.packetNumber);
        byte[] longWire = QuicPacket.buildLongHeaderPacket(QuicVersion.V1, QuicPacket.TYPE_HANDSHAKE, CID, CID, null, number, width, PAYLOAD, KEY, IV, KEY, 0);
        QuicPacket.ParsedPacket longPacket = QuicPacket.parseLongHeader(longWire, 0, longWire.length);
        assertTrue(QuicPacket.decryptLongHeaderPacket(longWire, 0, longPacket, KEY, IV, KEY, largest));
        assertEquals(number, longPacket.packetNumber);
    }

    @Test
    public void longHeaderAtZeroOffset() throws Exception {
        checkLongHeader(0);
    }

    @Test
    public void longHeaderAfterAnotherPacket() throws Exception {
        checkLongHeader(57);
    }

    @Test
    public void longHeaderAfterOddPrefix() throws Exception {
        checkLongHeader(1);
    }

    @Test
    public void shortHeaderAfterAnotherPacket() throws Exception {
        for (int offset : new int[] { 0, 1, 57 }) {
            byte[] packet = QuicPacket.buildShortHeaderPacket(CID, 256, PAYLOAD, KEY, IV, KEY);
            byte[] datagram = new byte[offset + packet.length];
            Arrays.fill(datagram, 0, offset, (byte) 0x55);
            System.arraycopy(packet, 0, datagram, offset, packet.length);
            byte[] prefix = Arrays.copyOf(datagram, offset);
            QuicPacket.ParsedPacket parsed = QuicPacket.decryptShortHeaderPacket(datagram, offset, packet.length, CID.length, KEY, IV, KEY, 256);
            assertNotNull(parsed, "offset=" + offset);
            assertEquals(256, parsed.packetNumber);
            assertArrayEquals(PAYLOAD, parsed.payload);
            assertArrayEquals(prefix, Arrays.copyOf(datagram, offset));
        }
    }

    @Test
    public void headerSampleCannotBorrowBytesFromFollowingPacket() {
        byte[] datagram = new byte[100];
        byte[] unchanged = datagram.clone();
        assertThrows(IllegalArgumentException.class, () -> QuicCrypto.removeHeaderProtection(datagram, 10, 40, 21, KEY, true));
        assertArrayEquals(unchanged, datagram);
    }

    private void checkLongHeader(int offset) throws Exception {
        for (long number : new long[] { 0, 255, 256, 65536 }) {
            byte[] packet = QuicPacket.buildLongHeaderPacket(QuicPacket.TYPE_HANDSHAKE, 1, CID, CID, null, number, PAYLOAD, KEY, IV, KEY, 0);
            byte[] datagram = new byte[offset + packet.length];
            Arrays.fill(datagram, 0, offset, (byte) 0x55);
            System.arraycopy(packet, 0, datagram, offset, packet.length);
            byte[] prefix = Arrays.copyOf(datagram, offset);
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(datagram, offset, packet.length);
            assertNotNull(parsed);
            assertTrue(QuicPacket.decryptLongHeaderPacket(datagram, offset, parsed, KEY, IV, KEY, number), "offset=" + offset + ", number=" + number);
            assertEquals(number, parsed.packetNumber);
            assertArrayEquals(PAYLOAD, parsed.payload);
            assertArrayEquals(prefix, Arrays.copyOf(datagram, offset), "preceding packet must not be changed");
        }
    }
}
