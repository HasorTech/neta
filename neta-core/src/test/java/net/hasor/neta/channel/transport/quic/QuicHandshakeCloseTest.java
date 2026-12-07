/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class QuicHandshakeCloseTest {
    @Test
    public void protectedHandshakeRequiresAtLeastOneFrame() throws Exception {
        for (boolean client : new boolean[] { false, true }) {
            try (DatagramChannel socket = DatagramChannel.open()) {
                QuicSoConfig config = new QuicSoConfig();
                config.setSslConfig(client ? QuicTlsTestSupport.clientConfig() : QuicTlsTestSupport.serverConfig());
                QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(client, config, socket, new InetSocketAddress(12345), false);
                assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, assertThrows(QuicException.class, () -> handshake.checkPeerClose(new byte[0])).getErrorCode());
                handshake.checkPeerClose(new byte[] { QuicFrameType.PADDING });
            }
        }
    }

    @Test
    public void peerCloseAfterAckAndCryptoTerminatesBothRoles() throws Exception {
        byte[] payload = frames(0, 1, 2, 0, 0, 0, 0, 6, 0, 2, 0x55, 0x1c, 0x178, 6, 0);
        for (boolean client : new boolean[] { true, false }) {
            try (DatagramChannel socket = DatagramChannel.open()) {
                QuicAsyncChannelHandshake handshake = handshake(socket, client);
                QuicException failure = assertThrows(QuicException.class, () -> handshake.checkPeerClose(payload));
                assertEquals(0x178, failure.getErrorCode());
                assertTrue(handshake.isAborted());
            }
        }
    }

    @Test
    public void peerCloseAfterEcnAckPreservesLargeErrorCode() throws Exception {
        long code = (1L << 40) + 10;
        assertClosed(frames(3, 0, 0, 0, 0, 1, 2, 3, 0x1c, code, 6, 0), code);
    }

    @Test
    public void validAckAndCryptoDoNotAbortHandshake() throws Exception {
        try (DatagramChannel socket = DatagramChannel.open()) {
            QuicAsyncChannelHandshake handshake = handshake(socket, true);
            handshake.checkPeerClose(frames(2, 4, 0, 1, 0, 0, 0, 6, 0, 2, 0x1c, 0));
            assertFalse(handshake.isAborted());
        }
    }

    @Test
    public void truncatedCloseMustNotAcceptPeerErrorCode() throws Exception {
        assertMalformed(frames(0x1c, 0x178), 7);
        assertMalformed(frames(0x1c, 0x178, 6, 10, 0), 7);
        assertMalformed(frames(0x1c, 0x178, 6, 1L << 40), 7);
    }

    @Test
    public void truncatedCryptoMustNotScanItsContentsAsClose() throws Exception {
        assertMalformed(frames(6, 0, 50, 0x1c, 0x178, 6, 0), 7);
        assertMalformed(frames(6, 0, 1L << 40), 7);
    }

    @Test
    @Timeout(value = 1000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void oversizedAckRangeCountTerminatesAtPacketBoundary() throws Exception {
        assertMalformed(frames(2, 0, 0, (1L << 62) - 1, 0), 7);
    }

    @Test
    public void largeFrameTypeCannotAliasPadding() throws Exception {
        assertMalformed(frames(1L << 32, 0x1c, 0x178, 6, 0), 7);
    }

    @Test
    public void applicationCloseIsNotLegalAtHandshakeLevel() throws Exception {
        assertMalformed(frames(0x1d, 0, 0), 10);
    }

    @Test
    public void frameTypeMustUseShortestEncoding() throws Exception {
        assertMalformed(new byte[] { 0x40, 0 }, 10);
    }

    private void assertClosed(byte[] payload, long code) throws Exception {
        try (DatagramChannel socket = DatagramChannel.open()) {
            QuicAsyncChannelHandshake handshake = handshake(socket, true);
            assertEquals(code, assertThrows(QuicException.class, () -> handshake.checkPeerClose(payload)).getErrorCode());
            assertTrue(handshake.isAborted());
        }
    }

    private void assertMalformed(byte[] payload, long code) throws Exception {
        try (DatagramChannel socket = DatagramChannel.open()) {
            QuicAsyncChannelHandshake handshake = handshake(socket, true);
            assertEquals(code, assertThrows(QuicException.class, () -> handshake.checkPeerClose(payload)).getErrorCode());
            assertFalse(handshake.isAborted(), "malformed input is not a valid peer close");
        }
    }

    private QuicAsyncChannelHandshake handshake(DatagramChannel socket, boolean client) {
        return new QuicAsyncChannelHandshake(client, new QuicSoConfig(), socket, new InetSocketAddress("127.0.0.1", 12345), false);
    }

    private byte[] frames(long... values) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (long value : values)
            bytes.write(QuicVarInt.encode(value));

        return bytes.toByteArray();
    }
}
