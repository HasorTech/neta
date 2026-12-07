/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.crypto;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class QuicX25519Test {
    // RFC 7748 section 6.1, independent of Neta's TLS transcript and packet implementation.
    private static final byte[] ALICE        = scalar("77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a");
    private static final byte[] BOB          = scalar("5dab087e624a8a4b79e17f8b83800ee66f3bb1292618b6fd1c2f8b27ff88e0eb");
    private static final byte[] ALICE_PUBLIC = hex("8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a");
    private static final byte[] BOB_PUBLIC   = hex("de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f");
    private static final byte[] SHARED       = hex("4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742");

    @Test
    public void publicKeysMatchRfc7748() throws Exception {
        assertArrayEquals(ALICE_PUBLIC, QuicCrypto.x25519KeyGen(ALICE));
        assertArrayEquals(BOB_PUBLIC, QuicCrypto.x25519KeyGen(BOB));
    }

    @Test
    public void sharedSecretsMatchRfc7748InBothDirections() throws Exception {
        assertArrayEquals(SHARED, QuicCrypto.x25519SharedSecret(ALICE, BOB_PUBLIC));
        assertArrayEquals(SHARED, QuicCrypto.x25519SharedSecret(BOB, ALICE_PUBLIC));
    }

    @Test
    public void ignoresPeerUnusedHighBitWithoutMutatingInput() throws Exception {
        byte[] peer = BOB_PUBLIC.clone();
        peer[31] |= (byte) 0x80;
        byte[] before = peer.clone();
        assertArrayEquals(SHARED, QuicCrypto.x25519SharedSecret(ALICE, peer));
        assertArrayEquals(before, peer);
    }

    @Test
    public void acceptsNonCanonicalPeerCoordinate() throws Exception {
        byte[] base = new byte[32];
        base[0] = 9;
        byte[] equivalent = new byte[32];
        Arrays.fill(equivalent, (byte) 0xff);
        equivalent[0] = (byte) 0xf6; // 2^255 - 19 + 9
        equivalent[31] = 0x7f;
        assertArrayEquals(QuicCrypto.x25519SharedSecret(ALICE, base), QuicCrypto.x25519SharedSecret(ALICE, equivalent));
    }

    @Test
    public void rejectsZeroOrderPointInsteadOfReturningZeroSecret() {
        assertThrows(GeneralSecurityException.class, () -> QuicCrypto.x25519SharedSecret(ALICE, new byte[32]));
    }

    @Test
    public void rejectsOrderTwoPointInsteadOfReturningZeroSecret() {
        byte[] peer = new byte[32];
        peer[0] = 1;
        assertThrows(GeneralSecurityException.class, () -> QuicCrypto.x25519SharedSecret(ALICE, peer));
    }

    @Test
    public void rejectsInvalidPeerKeyWidth() {
        for (int length : new int[] { 0, 31, 33 }) {
            byte[] peer = Arrays.copyOf(BOB_PUBLIC, length);
            assertThrows(GeneralSecurityException.class, () -> QuicCrypto.x25519SharedSecret(ALICE, peer));
        }
    }

    private static byte[] scalar(String value) {
        byte[] bytes = hex(value);
        bytes[0] &= (byte) 0xf8;
        bytes[31] &= 0x7f;
        bytes[31] |= 0x40;
        return bytes;
    }

    private static byte[] hex(String value) {
        return HexFormat.of().parseHex(value);
    }
}
