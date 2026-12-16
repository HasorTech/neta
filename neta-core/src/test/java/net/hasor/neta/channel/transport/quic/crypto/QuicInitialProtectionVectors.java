/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.crypto;
import java.util.Arrays;
import java.util.HexFormat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;

public final class QuicInitialProtectionVectors {
    private QuicInitialProtectionVectors() {
    }

    public static void assertProtection(byte[][] keys, long packetNumber, byte[] header, byte[] payload, byte[] expectedPacket, String expectedNonce, String expectedSample, String expectedMask) throws Exception {
        byte[] nonce = QuicCrypto.createNonce(keys[1], packetNumber);
        assertArrayEquals(HexFormat.of().parseHex(expectedNonce), nonce);
        byte[] encrypted = QuicCrypto.aesGcmEncrypt(keys[0], nonce, payload, header);
        assertArrayEquals(Arrays.copyOfRange(expectedPacket, header.length, expectedPacket.length), encrypted);
        int pnLength = (header[0] & 3) + 1;
        int pnOffset = header.length - pnLength;
        byte[] packet = Arrays.copyOf(header, header.length + encrypted.length);
        System.arraycopy(encrypted, 0, packet, header.length, encrypted.length);
        byte[] sample = Arrays.copyOfRange(packet, pnOffset + 4, pnOffset + 20);
        assertArrayEquals(HexFormat.of().parseHex(expectedSample), sample);
        byte[] mask = QuicCipher.TLS_AES_128_GCM_SHA256.headerProtectionMask(keys[2], sample);
        assertArrayEquals(HexFormat.of().parseHex(expectedMask), Arrays.copyOf(mask, 5));
        // Preserve the RFC's explicit PN width; the normal builder may choose a shorter valid width.
        QuicCrypto.applyHeaderProtection(packet, pnOffset, pnLength, keys[2], true);
        assertArrayEquals(expectedPacket, packet);
    }
}
