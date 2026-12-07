/*
 * Copyright 2008-2009 the original author or authors.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;

/** Builds an otherwise valid client Initial with a corrupted authentication tag. */
public final class QuicUnauthenticatedInputTestSupport {
    private QuicUnauthenticatedInputTestSupport() {
    }

    public static byte[] badInitial(QuicVersion version, byte[] dcid) throws Exception {
        byte[][] secrets = QuicCrypto.deriveInitialSecrets(dcid, version);
        byte[][] keys = QuicCrypto.derivePacketKeys(secrets[0], version);
        try {
            byte[] packet = QuicPacket.buildLongHeaderPacket(version, QuicPacket.TYPE_INITIAL, dcid, new byte[8], new byte[0], 0, new byte[] { (byte) QuicFrameType.PING }, keys[0], keys[1], keys[2], 1200);
            packet[packet.length - 1] ^= 1;
            byte[] check = packet.clone();
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(check, 0, check.length);
            if (parsed == null || QuicPacket.decryptLongHeaderPacket(check, 0, parsed, keys[0], keys[1], keys[2], 0)) {
                throw new AssertionError("Test Initial did not fail packet authentication");
            }
            return packet;
        } finally {
            for (byte[] secret : secrets) {
                Arrays.fill(secret, (byte) 0);
            }
            for (byte[] key : keys) {
                Arrays.fill(key, (byte) 0);
            }
        }
    }
}
