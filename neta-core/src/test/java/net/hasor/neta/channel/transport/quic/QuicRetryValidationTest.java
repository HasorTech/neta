/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.packet.QuicRetryPacket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class QuicRetryValidationTest {
    @Test
    public void emptyTokenIsRejected() throws Exception {
        try (Fixture f = new Fixture(QuicVersion.V1)) {
            assertFalse(f.retry(new byte[8], new byte[0], false));
        }
    }

    @Test
    public void originalDestinationCidCannotBeRetrySource() throws Exception {
        try (Fixture f = new Fixture(QuicVersion.V1)) {
            assertFalse(f.retry(f.original, new byte[] { 1 }, false));
        }
    }

    @Test
    public void validInitialPreventsRetryEvenBeforeServerHello() throws Exception {
        try (Fixture f = new Fixture(QuicVersion.V1)) {
            QuicPacket.ParsedPacket initial = new QuicPacket.ParsedPacket();
            initial.scid = new byte[8];
            initial.payload = QuicControlFrames.buildAckFrame(0, 0);
            f.handshake.processClientInitialResponse(initial);
            assertFalse(f.retry(new byte[8], new byte[] { 1 }, false));
        }
    }

    @Test
    public void zeroLengthRetrySourceCidIsAllowed() throws Exception {
        try (Fixture f = new Fixture(QuicVersion.V1)) {
            assertTrue(f.retry(new byte[0], new byte[] { 1 }, false));
        }
    }

    @Test
    public void invalidTagDoesNotPreventValidRetry() throws Exception {
        try (Fixture f = new Fixture(QuicVersion.V2)) {
            assertFalse(f.retry(new byte[8], new byte[] { 1 }, true));
            assertTrue(f.retry(new byte[8], new byte[] { 1 }, false));
        }
    }

    @Test
    public void secondRetryIsIgnored() throws Exception {
        try (Fixture f = new Fixture(QuicVersion.V2)) {
            assertTrue(f.retry(new byte[8], new byte[] { 1 }, false));
            assertFalse(f.retry(new byte[8], new byte[] { 2 }, false));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void retryKeepsClientHelloSourceCidAndIncreasingPacketNumbers() throws Exception {
        for (QuicVersion version : new QuicVersion[] { QuicVersion.V1, QuicVersion.V2 }) {
            try (Fixture f = new Fixture(version)) {
                QuicPacket.ParsedPacket before = f.receiveInitial(f.original);
                byte[] retryCid = new byte[8];
                byte[] token = { 1, 2, 3, 4 };
                assertTrue(f.retry(retryCid, token, false));
                QuicPacket.ParsedPacket after = f.receiveInitial(retryCid);
                assertArrayEquals(before.scid, after.scid);
                assertArrayEquals(retryCid, after.dcid);
                assertArrayEquals(token, after.token);
                assertTrue(after.packetNumber > before.packetNumber);
                long[] beforeCrypto = QuicControlFrames.parseCryptoFrame(before.payload, 0);
                long[] afterCrypto = QuicControlFrames.parseCryptoFrame(after.payload, 0);
                assertArrayEquals(Arrays.copyOfRange(before.payload, (int) beforeCrypto[1], (int) (beforeCrypto[1] + beforeCrypto[2])), Arrays.copyOfRange(after.payload, (int) afterCrypto[1], (int) (afterCrypto[1] + afterCrypto[2])));
            }
        }
    }

    @Test
    public void initialTokenLengthCannotWrapIntoSmallAllocation() {
        for (long length : new long[] { 0x100000001L, (1L << 62) - 1 }) {
            byte[] encoded = QuicVarInt.encode(length);
            byte[] packet = ByteBuffer.allocate(7 + 16 + encoded.length + 22).put((byte) 0xc0).putInt(1).put((byte) 8).put(new byte[8]).put((byte) 8).put(new byte[8]).put(encoded).put((byte) 42).put((byte) 20).put(new byte[20]).array();
            assertNull(QuicPacket.parseLongHeader(packet, 0, packet.length));
        }
    }

    @Test
    public void truncatedInitialTokenLengthIsDiscarded() {
        byte[] packet = ByteBuffer.allocate(24).put((byte) 0xc0).putInt(1).put((byte) 8).put(new byte[8]).put((byte) 8).put(new byte[8]).put((byte) 0xc0).array();
        assertNull(QuicPacket.parseLongHeader(packet, 0, packet.length));
    }

    private static final class Fixture implements AutoCloseable {
        final DatagramChannel           local = DatagramChannel.open();
        final DatagramChannel           peer  = DatagramChannel.open();
        final QuicVersion               version;
        final QuicAsyncChannelHandshake handshake;
        final byte[]                    original;

        private Fixture(QuicVersion version) throws Exception {
            this.version = version;
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicSoConfig config = new QuicSoConfig().setQuicVersion(version);
            config.setSslConfig(QuicTlsTestSupport.clientConfig());
            handshake = new QuicAsyncChannelHandshake(true, config, local, peer.getLocalAddress(), false);
            handshake.initTlsEngine();
            handshake.initiateClientHandshake(peer.getLocalAddress());
            original = handshake.getRemoteCid().clone();
        }

        private boolean retry(byte[] scid, byte[] token, boolean corrupt) throws Exception {
            byte[] dcid = handshake.getLocalCid();
            byte[] header = ByteBuffer.allocate(7 + dcid.length + scid.length + token.length).put((byte) (0xc0 | version.logicalToWireType(QuicPacket.TYPE_RETRY) << 4)).putInt(version.getVersion()).put((byte) dcid.length).put(dcid).put((byte) scid.length).put(scid).put(token).array();
            byte[] tag = QuicCrypto.computeRetryIntegrityTag(original, header, version);
            if (corrupt) {
                tag[0] ^= 1;
            }
            byte[] packet = ByteBuffer.allocate(header.length + 16).put(header).put(tag).array();
            return handshake.processRetry(QuicRetryPacket.decode(packet, 0, packet.length), packet);
        }

        private QuicPacket.ParsedPacket receiveInitial(byte[] keyCid) throws Exception {
            java.net.DatagramPacket packet = new java.net.DatagramPacket(new byte[4096], 4096);
            peer.socket().setSoTimeout(1000);
            peer.socket().receive(packet);
            assertTrue(packet.getLength() >= 1200);
            byte[] wire = Arrays.copyOf(packet.getData(), packet.getLength());
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(wire, 0, wire.length);
            byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(keyCid, version)[0], version);
            assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, parsed, keys[0], keys[1], keys[2], 0));
            return parsed;
        }

        public void close() throws Exception {
            handshake.stopRecovery();
            try {
                local.close();
            } finally {
                peer.close();
            }
        }
    }
}
