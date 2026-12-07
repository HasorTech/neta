/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;

class QuicPeerUdpPayloadParameterTest {
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void acceptsDefaultAndEncodedLimits(boolean client) throws Exception {
        assertParameter(client, null, 65527, 0);
        assertParameter(client, 1200L, 1200, 0);
        assertParameter(client, 1452L, 1452, 0);
        assertParameter(client, (1L << 62) - 1, (1L << 62) - 1, 0);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void rejectsBelowMinimum(boolean client) throws Exception {
        assertParameter(client, 1199L, 65527, QuicErrorCode.TRANSPORT_PARAMETER_ERROR);
    }

    private void assertParameter(boolean client, Long advertised, long expected, long error) throws Exception {
        QuicSoConfig config = new QuicSoConfig();
        InetSocketAddress remote = new InetSocketAddress("127.0.0.1", 4443);
        byte[] sourceCid = { 1, 2, 3, 4 };
        byte[] originalDcid = { 5, 6, 7, 8 };
        try (DatagramChannel udp = DatagramChannel.open()) {
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(client, config, udp, remote, false);
            ByteArrayOutputStream parameters = new ByteArrayOutputStream();
            parameter(parameters, 0x0f, sourceCid);
            if (client)
                parameter(parameters, 0x00, originalDcid);
            if (advertised != null)
                parameter(parameters, 0x03, QuicVarInt.encode(advertised));
            QuicInitConfigData data = handshake.readPeerConfig(remote, parameters.toByteArray(), originalDcid, sourceCid);
            assertEquals(error, handshake.getPeerTransportParamError());
            assertEquals(expected, data.getPeerMaxUdpPayloadSize());
            if (error == 0 && advertised == null) {
                assertEquals(2, handshake.getPeerActiveConnectionIdLimit());
                assertEquals(0, data.getPeerMaxData());
                assertEquals(0, data.getPeerMaxStreamsBidi());
                assertEquals(0, data.getPeerMaxStreamsUni());
                assertEquals(0, data.getPeerStreamMaxDataBidiLocal());
                assertEquals(0, data.getPeerStreamMaxDataBidiRemote());
                assertEquals(0, data.getPeerStreamMaxDataUni());
            }
        }
    }

    private void parameter(ByteArrayOutputStream out, int id, byte[] value) throws Exception {
        out.write(QuicVarInt.encode(id));
        out.write(QuicVarInt.encode(value.length));
        out.write(value);
    }
}
