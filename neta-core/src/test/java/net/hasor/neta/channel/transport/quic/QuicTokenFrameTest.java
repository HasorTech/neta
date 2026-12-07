/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class QuicTokenFrameTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverRejectsClientToken() throws Throwable {
        assertRejected(false, new byte[] { 7, 1, 42 }, QuicErrorCode.PROTOCOL_VIOLATION);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientRejectsEmptyToken() throws Throwable {
        assertRejected(true, new byte[] { 7, 0 }, QuicErrorCode.FRAME_ENCODING_ERROR);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientRejectsTruncatedToken() throws Throwable {
        assertRejected(true, new byte[] { 7, 2, 42 }, QuicErrorCode.FRAME_ENCODING_ERROR);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientRejectsTruncatedLength() throws Throwable {
        assertRejected(true, new byte[] { 7, (byte) 0xc0 }, QuicErrorCode.FRAME_ENCODING_ERROR);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tokenLengthCannotNarrowToSmallInteger() throws Throwable {
        byte[] length = QuicVarInt.encode(0x100000001L);
        byte[] frame = ByteBuffer.allocate(2 + length.length).put((byte) 7).put(length).put((byte) 42).array();
        assertRejected(true, frame, QuicErrorCode.FRAME_ENCODING_ERROR);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientCanDiscardValidTokensWithoutClosingOrCaching() throws Throwable {
        try (Fixture f = new Fixture(true)) {
            f.transport.dispatchReceivedFrames(0, new byte[] { 7, 1, 42, 7, 2, 43, 44, 1 });
            assertFalse(f.transport.isClosed());
        }
    }

    private void assertRejected(boolean client, byte[] frame, long error) throws Throwable {
        try (Fixture f = new Fixture(client)) {
            f.transport.dispatchReceivedFrames(0, frame);
            assertTrue(f.transport.isClosed());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            ByteBuffer bytes = ByteBuffer.allocate(2048);

            while (System.nanoTime() < deadline) {
                bytes.clear();
                if (f.peer.receive(bytes) != null && (bytes.get(0) & 0x80) == 0) {
                    byte[] packet = new byte[bytes.position()];
                    bytes.flip();
                    bytes.get(packet);
                    byte[] payload = QuicPacket.parseRawShortHeader(packet, 8).payload;
                    assertEquals(QuicFrameType.CONNECTION_CLOSE, payload[0]);
                    assertEquals(error, QuicVarInt.decode(payload, 1)[0]);
                    return;
                }

                Thread.sleep(1);
            }
            fail("No CONNECTION_CLOSE packet");
        }
    }

    private static final class Fixture implements AutoCloseable {
        final SoContextService context = WriteRetryTestHelper.createContextService();
        final DatagramChannel  local   = DatagramChannel.open();
        final DatagramChannel  peer    = DatagramChannel.open();
        final QuicChannelAsync transport;

        private Fixture(boolean client) throws Throwable {
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.configureBlocking(false);
            QuicSoConfig config = new QuicSoConfig();
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(client, config, local, peer.getLocalAddress(), false);
            QuicPacket.ParsedPacket hello = new QuicPacket.ParsedPacket();
            hello.scid = new byte[8];
            hello.payload = QuicControlFrames.buildCryptoFrame(0, new byte[0]);
            if (client) {
                handshake.initiateClientHandshake(peer.getLocalAddress());
                handshake.processClientInitialResponse(hello);
            } else {
                handshake.processServerInitial(hello, peer.getLocalAddress());
            }
            transport = new QuicChannelAsync(handshake.buildInitConfigData(local.getLocalAddress(), peer.getLocalAddress()), local, config, context, c -> {
            }, client ? null : new QuicListen(100, (InetSocketAddress) local.getLocalAddress(), null, c -> {
            }, context, config), handshake);
            context.initChannel(new QuicChannel(transport), true);
        }

        public void close() throws Exception {
            try {
                transport.close();
            } finally {
                local.close();
                peer.close();
                context.shutdown();
            }
        }
    }
}
