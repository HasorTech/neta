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
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class QuicClientHandshakeTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void retransmittedServerHelloDoesNotReplaceHandshakeKeys() throws Exception {
        SslCertConfig tls = QuicTlsTestSupport.serverConfig();
        QuicSoConfig config = new QuicSoConfig();
        config.setSslConfig(tls);
        try (DatagramChannel server = DatagramChannel.open(); DatagramChannel client = DatagramChannel.open()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, config, client, server.getLocalAddress(), false);
            handshake.initTlsEngine();
            handshake.initiateClientHandshake(server.getLocalAddress());
            ByteBuffer received = ByteBuffer.allocate(4096);
            server.receive(received);
            byte[] wire = Arrays.copyOf(received.array(), received.position());
            QuicPacket.ParsedPacket initial = QuicPacket.parseLongHeader(wire, 0, wire.length);
            assertNotNull(initial);
            byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(initial.dcid, QuicVersion.V1)[0], QuicVersion.V1);
            assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, initial, keys[0], keys[1], keys[2], 0));
            long[] crypto = QuicControlFrames.parseCryptoFrame(initial.payload, 0);
            assertNotNull(crypto);
            byte[] hello = Arrays.copyOfRange(initial.payload, (int) crypto[1], (int) (crypto[1] + crypto[2]));
            QuicTlsEngine peer = QuicTlsTestSupport.engine(tls, config, null);
            assertTrue(peer.processClientHello(hello));
            QuicPacket.ParsedPacket response = new QuicPacket.ParsedPacket();
            response.scid = new byte[8];
            response.payload = QuicControlFrames.buildCryptoFrame(0, peer.getServerHelloBytes());
            assertTrue(handshake.processClientInitialResponse(response));
            byte[][] expected = peer.getServerHandshakeKeys();
            assertDecrypts(handshake, expected);
            response.packetNumber = 1;

            assertTrue(handshake.processClientInitialResponse(response));
            assertDecrypts(handshake, expected);
        }
    }

    private void assertDecrypts(QuicAsyncChannelHandshake handshake, byte[][] keys) throws Exception {
        byte[] payload = QuicControlFrames.buildCryptoFrame(0, new byte[32]);
        byte[] packet = QuicPacket.buildLongHeaderPacket(QuicPacket.TYPE_HANDSHAKE, 1, new byte[8], new byte[8], null, 0, payload, keys[0], keys[1], keys[2], 0);
        QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(packet, 0, packet.length);
        assertNotNull(parsed);
        assertTrue(handshake.decryptLongHeaderPacket(packet, 0, parsed, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE), "the server's original Handshake keys must remain valid");
        assertArrayEquals(payload, parsed.payload);
    }
}
