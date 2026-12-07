/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class QuicHandshakeAckErrorFrameTest {
    @Test
    public void nonMinimalAckTypeStillReportsTheDecodedFrameType() throws Exception {
        try (DatagramChannel socket = DatagramChannel.open()) {
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, new QuicSoConfig(), socket, new InetSocketAddress(12345), false);
            for (byte type : new byte[] { QuicFrameType.ACK, QuicFrameType.ACK_ECN }) {
                QuicException error = assertThrows(QuicException.class, () -> handshake.checkPeerClose(new byte[] { 0x40, type }));
                assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, error.getErrorCode());
                assertEquals(type, QuicException.triggeringFrame(error));
            }
            QuicException ping = assertThrows(QuicException.class, () -> handshake.checkPeerClose(new byte[] { 0x40, QuicFrameType.PING }));
            assertEquals(QuicFrameType.PING, QuicException.triggeringFrame(ping));
            QuicException unknown = assertThrows(QuicException.class, () -> handshake.checkPeerClose(new byte[] { 0x40 }));
            assertEquals(0, QuicException.triggeringFrame(unknown));
        }
    }

    @Test
    public void malformedAckReportsItsActualFrameType() throws Exception {
        try (DatagramChannel socket = DatagramChannel.open()) {
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, new QuicSoConfig(), socket, new InetSocketAddress(12345), false);
            for (byte type : new byte[] { QuicFrameType.ACK, QuicFrameType.ACK_ECN }) {
                QuicException error = assertThrows(QuicException.class, () -> handshake.checkPeerClose(new byte[] { type, 0 }));
                assertEquals(QuicErrorCode.FRAME_ENCODING_ERROR, error.getErrorCode());
                assertEquals(type, QuicException.triggeringFrame(error));
                assertFalse(handshake.isAborted());
            }
        }
    }

    @Test
    public void acknowledgmentOfUnsentPacketReportsItsActualFrameType() throws Exception {
        for (byte type : new byte[] { QuicFrameType.ACK, QuicFrameType.ACK_ECN }) {
            try (DatagramChannel socket = DatagramChannel.open()) {
                QuicSoConfig config = new QuicSoConfig();
                config.setSslConfig(QuicTlsTestSupport.serverConfig());
                QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(false, config, socket, new InetSocketAddress(12345), false);
                QuicPacket.ParsedPacket packet = new QuicPacket.ParsedPacket();
                packet.scid = new byte[8];
                packet.payload = type == QuicFrameType.ACK ? new byte[] { type, 0, 0, 0, 0 } : new byte[] { type, 0, 0, 0, 0, 0, 0, 0 };
                QuicException error = assertThrows(QuicException.class, () -> handshake.processServerInitial(packet, new InetSocketAddress(12345)));
                assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, error.getErrorCode());
                assertEquals(type, QuicException.triggeringFrame(error));
                assertEquals(0, handshake.getSentPacketTracker().getBytesInFlight());
            }
        }
    }

    @Test
    public void errorsWithoutFrameContextUseUnknownType() {
        assertEquals(0, QuicException.triggeringFrame(new QuicException(QuicErrorCode.INTERNAL_ERROR, "unknown")));
    }
}
