/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.ByteArrayOutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.parameter.QuicVersionInformation;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsAlertException;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class QuicVersionInformationTest {
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void serverRetainsOriginalInitialReadKeysUntilNegotiatedHandshake(boolean startV2) throws Exception {
        QuicVersion first = startV2 ? QuicVersion.V2 : QuicVersion.V1;
        QuicVersion selected = startV2 ? QuicVersion.V1 : QuicVersion.V2;
        byte[] cid = new byte[8];
        byte[][] initialKeys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(cid, first)[0], first);
        QuicSoConfig config = new QuicSoConfig().setQuicVersion(selected);
        config.setSslConfig(QuicTlsTestSupport.serverConfig());
        try (DatagramChannel udp = DatagramChannel.open(); DatagramChannel peer = DatagramChannel.open()) {
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicAsyncChannelHandshake server = new QuicAsyncChannelHandshake(false, config, first, udp, peer.getLocalAddress(), false);
            try {
                server.deriveInitialKeys(cid);
                server.initTlsEngine();
                server.recordReceivedDatagram(1200);
                ByteArrayOutputStream parameters = new ByteArrayOutputStream();
                parameters.writeBytes(parameter(15, cid));
                parameters.writeBytes(param(info(first.getVersion(), first.getVersion(), selected.getVersion())));
                byte[] hello = replaceParameters(client(first).generateClientHello(), true, parameters.toByteArray());
                byte[] wire = QuicPacket.buildLongHeaderPacket(first, QuicPacket.TYPE_INITIAL, cid, cid, null, 0, QuicControlFrames.buildCryptoFrame(0, hello), initialKeys[0], initialKeys[1], initialKeys[2], 1200);
                QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(wire, 0, wire.length);
                assertTrue(server.decryptLongHeaderPacket(wire, 0, packet, QuicAsyncChannelHandshake.LEVEL_INITIAL));
                assertTrue(server.processServerInitial(packet, peer.getLocalAddress()));
                assertSame(selected, server.getQuicVersion());

                byte[] ping = { QuicFrameType.PING };
                byte[] delayed = QuicPacket.buildLongHeaderPacket(first, QuicPacket.TYPE_INITIAL, cid, cid, null, 1, ping, initialKeys[0], initialKeys[1], initialKeys[2], 1200);
                packet = QuicPacket.parseLongHeader(delayed, 0, delayed.length);
                assertTrue(server.acceptsServerHandshakePacket(packet));
                assertTrue(server.decryptLongHeaderPacket(delayed.clone(), 0, packet, QuicAsyncChannelHandshake.LEVEL_INITIAL));
                byte[][] handshakeKeys = server.getTlsEngine().getClientHandshakeKeys();
                for (QuicVersion version : new QuicVersion[] { first, selected }) {
                    wire = QuicPacket.buildLongHeaderPacket(version, QuicPacket.TYPE_HANDSHAKE, cid, cid, null, 0, ping, handshakeKeys[0], handshakeKeys[1], handshakeKeys[2], 0);
                    QuicPacket.ParsedPacket handshake = QuicPacket.parseLongHeader(wire, 0, wire.length);
                    assertEquals(version == selected, server.acceptsServerHandshakePacket(handshake));
                    assertEquals(version == selected, server.decryptLongHeaderPacket(wire, 0, handshake, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE));
                    if (version == selected) {
                        server.processServerHandshake(handshake, peer.getLocalAddress());
                    }
                }
                assertFalse(server.acceptsServerHandshakePacket(packet));
                assertFalse(server.decryptLongHeaderPacket(delayed, 0, packet, QuicAsyncChannelHandshake.LEVEL_INITIAL));
            } finally {
                server.stopRecovery();
            }
        }
    }

    @Test
    public void preferredEndpointUsesNetworkOrderAndOriginalAddressFamily() throws Exception {
        InetSocketAddress ipv4 = new InetSocketAddress("127.0.0.2", 0xabcd);
        InetSocketAddress ipv6 = new InetSocketAddress(InetAddress.getByName("::1"), 0xcdef);
        byte[] fields = ByteBuffer.allocate(26).putShort((short) 1).put(ipv4.getAddress().getAddress()).putShort((short) ipv4.getPort()).put(ipv6.getAddress().getAddress()).putShort((short) ipv6.getPort()).array();
        assertEquals(ipv4, QuicPeerTransportParameters.preferredEndpoint(fields, 2, ipv4));
        assertEquals(ipv6, QuicPeerTransportParameters.preferredEndpoint(fields, 2, ipv6));
        Arrays.fill(fields, 2, 8, (byte) 0);
        assertEquals(ipv6, QuicPeerTransportParameters.preferredEndpoint(fields, 2, ipv4));
        Arrays.fill(fields, (byte) 0);
        assertNull(QuicPeerTransportParameters.preferredEndpoint(fields, 2, ipv6));
    }

    @ParameterizedTest
    @CsvSource({ "true,V1", "false,V1", "true,V2", "false,V2" })
    public void missingTransportExtensionRaisesTlsAlert(boolean receivingClient, String versionName) throws Exception {
        QuicVersion version = "V1".equals(versionName) ? QuicVersion.V1 : QuicVersion.V2;
        QuicTlsEngine client = client(version);
        QuicTlsEngine server = server(version);
        byte[] hello = client.generateClientHello();
        QuicTlsAlertException failure;
        if (receivingClient) {
            assertTrue(server.processClientHello(hello));
            assertTrue(client.processServerHello(server.getServerHelloBytes()));
            byte[] flight = replaceParameters(server.getHandshakeBytes(), false, null);
            failure = assertThrows(QuicTlsAlertException.class, () -> client.processServerHandshakeMessages(flight));
            assertNull(client.getClientAppTrafficSecret());
        } else {
            failure = assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(replaceParameters(hello, true, null)));
            assertNull(server.getServerHelloBytes());
        }
        assertEquals(109, QuicTlsAlertException.forHandshakeFailure(failure));
    }

    @ParameterizedTest
    @ValueSource(strings = { "040100040100", "04010040040100", "3f003f00", "0400", "0401ff", "04020001", "0c0100", "030244af", "0808d000000000000001", "0a0115", "0b0480004000", "0e0101" })
    public void rejectsInvalidTransportParameterEncoding(String encoded) throws Exception {
        QuicTlsEngine client = client(QuicVersion.V1);
        expectFailure(server(QuicVersion.V1), replaceParameters(client.generateClientHello(), true, java.util.HexFormat.of().parseHex(encoded)), 8);
    }

    @ParameterizedTest
    @ValueSource(strings = { "030244b0", "0808d000000000000000", "0908d000000000000000", "0c00", "04024001", "400480000008c000000000000001", "3f01ff", "0a0114", "0b027fff", "0e0102" })
    public void acceptsValidTransportParameterBoundary(String encoded) throws Exception {
        QuicTlsEngine client = client(QuicVersion.V1);
        byte[] hello = replaceParameters(client.generateClientHello(), true, java.util.HexFormat.of().parseHex(encoded));
        assertTrue(server(QuicVersion.V1).processClientHello(hello));
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 2, 13, 16 })
    public void clientCannotSendServerOnlyParameters(int type) throws Exception {
        byte[] value = switch (type) {
            case 2 -> new byte[16];
            case 13 -> preferredAddress(8);
            default -> new byte[] { 1 };
        };
        byte[] parameters = parameter(type, value);
        expectFailure(server(QuicVersion.V1), replaceParameters(client(QuicVersion.V1).generateClientHello(), true, parameters), 8);
    }

    @ParameterizedTest
    @CsvSource({ "0,0,8", "21,0,8", "8,-1,8", "8,1,8", "1,0,0", "20,0,0" })
    public void preferredAddressRequiresCompleteCidAndToken(int cidLength, int adjustment, int expectedError) throws Exception {
        byte[] address = preferredAddress(cidLength);
        byte[] parameters = parameter(13, Arrays.copyOf(address, address.length + adjustment));
        if (expectedError == 0) {
            QuicVersionInformation.validate(parameters, 1, true, 0);
        } else {
            QuicException error = assertThrows(QuicException.class, () -> QuicVersionInformation.validate(parameters, 1, true, 0));
            assertEquals(expectedError, error.getErrorCode());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void preferredAddressCannotAccompanyEmptyServerCid(boolean cidFirst) throws Exception {
        ByteArrayOutputStream parameters = new ByteArrayOutputStream();
        byte[] cid = parameter(15, new byte[0]);
        byte[] address = parameter(13, preferredAddress(8));
        parameters.writeBytes(cidFirst ? cid : address);
        parameters.writeBytes(cidFirst ? address : cid);
        QuicException error = assertThrows(QuicException.class, () -> QuicVersionInformation.validate(parameters.toByteArray(), 1, true, 0));
        assertEquals(8, error.getErrorCode());
    }

    @ParameterizedTest
    @CsvSource({ "0,21", "15,21", "16,21", "2,15", "2,17" })
    public void invalidServerCidOrResetTokenLengthIsRejected(int type, int length) {
        byte[] parameters = parameter(type, new byte[length]);
        QuicException error = assertThrows(QuicException.class, () -> QuicVersionInformation.validate(parameters, 1, true, 0));
        assertEquals(8, error.getErrorCode());
    }

    private static byte[] preferredAddress(int cidLength) {
        byte[] result = new byte[25 + cidLength + 16];
        result[0] = 127;
        result[3] = 1;
        result[5] = 80;
        result[24] = (byte) cidLength;
        return result;
    }

    private static byte[] parameter(int type, byte[] value) {
        ByteArrayOutputStream result = new ByteArrayOutputStream();
        result.writeBytes(QuicVarInt.encode(type));
        result.writeBytes(QuicVarInt.encode(value.length));
        result.writeBytes(value);
        return result.toByteArray();
    }

    @Test
    public void serverRejectsWrongChosenVersion() throws Exception {
        rejectClient(info(1, 1), 0x11);
    }

    @Test
    public void serverRejectsZeroChosenVersion() throws Exception {
        rejectClient(info(0, 0), 8);
    }

    @Test
    public void serverRejectsZeroAvailableVersion() throws Exception {
        rejectClient(info(QuicVersion.VERSION_2, 0), 8);
    }

    @Test
    public void serverRejectsMissingChosenInAvailable() throws Exception {
        rejectClient(info(QuicVersion.VERSION_2, 1), 8);
    }

    @Test
    public void serverRejectsShortVersionInformation() throws Exception {
        rejectClient(new byte[3], 8);
    }

    @Test
    public void serverRejectsUnalignedVersionInformation() throws Exception {
        rejectClient(new byte[9], 8);
    }

    @Test
    public void v2ServerRejectsMissingVersionInformation() throws Exception {
        rejectClient(null, 0x11);
    }

    @Test
    public void serverAcceptsUnknownNonzeroAvailableVersion() throws Exception {
        QuicTlsEngine client = client(QuicVersion.V2);
        QuicTlsEngine server = server(QuicVersion.V2);
        assertTrue(server.processClientHello(replaceParameters(client.generateClientHello(), true, param(info(QuicVersion.VERSION_2, 0x1a2a3a4a, QuicVersion.VERSION_2)))));
    }

    @Test
    public void v1ServerStillAcceptsPeerWithoutVersionInformation() throws Exception {
        assertTrue(server(QuicVersion.V1).processClientHello(replaceParameters(client(QuicVersion.V1).generateClientHello(), true, new byte[0])));
    }

    @Test
    public void clientRejectsWrongServerChosenVersionBeforeCertificateVerification() throws Exception {
        rejectServer(info(1, 1), 0x11);
    }

    @Test
    public void clientRejectsZeroServerAvailableVersion() throws Exception {
        rejectServer(info(QuicVersion.VERSION_2, 0), 8);
    }

    @Test
    public void v2ClientRejectsMissingVersionInformation() throws Exception {
        rejectServer(null, 0x11);
    }

    @Test
    public void duplicateVersionInformationIsRejected() throws Exception {
        byte[] one = param(info(QuicVersion.VERSION_2, QuicVersion.VERSION_2));
        byte[] two = ByteBuffer.allocate(one.length * 2).put(one).put(one).array();
        expectFailure(server(QuicVersion.V2), replaceParameters(client(QuicVersion.V2).generateClientHello(), true, two), 8);
    }

    @Test
    public void transportParameterLengthCannotWrapToInt() throws Exception {
        byte[] params = ByteBuffer.allocate(9).put((byte) 0x11).put(QuicVarInt.encode(1L << 32)).array();
        expectFailure(server(QuicVersion.V2), replaceParameters(client(QuicVersion.V2).generateClientHello(), true, params), 8);
    }

    @Test
    public void truncatedTransportParameterEnvelopeIsRejected() throws Exception {
        expectFailure(server(QuicVersion.V2), replaceParameters(client(QuicVersion.V2).generateClientHello(), true, new byte[] { (byte) 0xc0 }), 8);
    }

    @Test
    public void serverAvailableVersionsMayBeEmpty() throws Exception {
        QuicVersionInformation.validate(param(info(QuicVersion.VERSION_2)), QuicVersion.VERSION_2, true, 0);
    }

    @Test
    public void selectionDoesNotDependOnServerOrder() {
        int original = 0x12345678;
        assertEquals(QuicVersion.VERSION_2, QuicVersionInformation.selectVersion(original, new int[] { 1, QuicVersion.VERSION_2 }));
        assertEquals(QuicVersion.VERSION_2, QuicVersionInformation.selectVersion(original, new int[] { QuicVersion.VERSION_2, 1 }));
        assertEquals(1, QuicVersionInformation.selectVersion(1, new int[] { QuicVersion.VERSION_2, 1 }));
        assertEquals(0, QuicVersionInformation.selectVersion(1, new int[] { 0, 0x1a2a3a4a }));
    }

    @Test
    public void originalVersionInAuthenticatedListRejectsForgedNegotiation() {
        QuicException failure = assertThrows(QuicException.class, () -> QuicVersionInformation.validate(param(info(QuicVersion.VERSION_2, QuicVersion.VERSION_2, 1)), QuicVersion.VERSION_2, true, 1));
        assertEquals(0x11, failure.getErrorCode());
    }

    @Test
    public void missingInformationAfterNegotiatingV1UsesV1OnlyDefault() throws Exception {
        QuicVersionInformation.validate(new byte[0], 1, true, QuicVersion.VERSION_2);
    }

    @Test
    public void missingInformationAfterNegotiatingV2IsRejected() {
        QuicException failure = assertThrows(QuicException.class, () -> QuicVersionInformation.validate(new byte[0], QuicVersion.VERSION_2, true, 1));
        assertEquals(0x11, failure.getErrorCode());
    }

    @Test
    public void negotiatedVersionIsIncludedWhenValidatingAvailableList() throws Exception {
        QuicVersionInformation.validate(param(info(QuicVersion.VERSION_2, 0x1a2a3a4a)), QuicVersion.VERSION_2, true, 1);
        QuicVersionInformation.validate(param(info(1, 0x1a2a3a4a)), 1, true, QuicVersion.VERSION_2);
    }

    @Test
    public void emptyAvailableVersionsAfterNegotiationAreRejected() {
        QuicException failure = assertThrows(QuicException.class, () -> QuicVersionInformation.validate(param(info(QuicVersion.VERSION_2)), QuicVersion.VERSION_2, true, 1));
        assertEquals(0x11, failure.getErrorCode());
    }

    @Test
    public void parameterIdentifiersAreNotNarrowedToInt() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(QuicVarInt.encode((1L << 32) + 0x11));
        out.write(0);
        out.writeBytes(param(info(QuicVersion.VERSION_2, QuicVersion.VERSION_2)));
        QuicVersionInformation.validate(out.toByteArray(), QuicVersion.VERSION_2, false, 0);
    }

    @Test
    public void tlsEnginesPublishChosenVersionInBothDirections() throws Exception {
        for (QuicVersion version : new QuicVersion[] { QuicVersion.V1, QuicVersion.V2 }) {
            QuicTlsEngine client = client(version);
            QuicTlsEngine server = server(version);
            assertTrue(server.processClientHello(client.generateClientHello()));
            assertChosen(server.getPeerTransportParams(), version.getVersion());
            assertTrue(client.processServerHello(server.getServerHelloBytes()));
            assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
            assertChosen(client.getPeerTransportParams(), version.getVersion());
        }
    }

    private void rejectClient(byte[] value, long code) throws Exception {
        expectFailure(server(QuicVersion.V2), replaceParameters(client(QuicVersion.V2).generateClientHello(), true, param(value)), code);
    }

    private void expectFailure(QuicTlsEngine server, byte[] hello, long code) throws Exception {
        try {
            server.processClientHello(hello);
            fail("invalid version information accepted");
        } catch (QuicException expected) {
            assertEquals(code, expected.getErrorCode());
        }
        assertNull(server.getServerHelloBytes());
        assertNull(server.getClientAppTrafficSecret());
    }

    private void rejectServer(byte[] value, long code) throws Exception {
        QuicTlsEngine client = client(QuicVersion.V2);
        QuicTlsEngine server = server(QuicVersion.V2);
        assertTrue(server.processClientHello(client.generateClientHello()));
        assertTrue(client.processServerHello(server.getServerHelloBytes()));
        try {
            client.processServerHandshakeMessages(replaceParameters(server.getHandshakeBytes(), false, param(value)));
            fail("invalid version information accepted");
        } catch (QuicException expected) {
            assertEquals(code, expected.getErrorCode());
        }

        assertNull(client.getClientAppTrafficSecret());
        assertNull(client.clientHandshakeFlight());
    }

    private static QuicTlsEngine client(QuicVersion version) throws Exception {
        return QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig().setQuicVersion(version), null, true);
    }

    private static QuicTlsEngine server(QuicVersion version) throws Exception {
        return QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig().setQuicVersion(version), null, false);
    }

    private static byte[] info(int chosen, int... available) {
        ByteBuffer out = ByteBuffer.allocate(4 + available.length * 4).putInt(chosen);
        for (int version : available)
            out.putInt(version);

        return out.array();
    }

    private static byte[] param(byte[] value) {
        if (value == null) {
            return new byte[0];
        }

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(QuicVarInt.encode(0x11));
        out.writeBytes(QuicVarInt.encode(value.length));
        out.writeBytes(value);
        return out.toByteArray();
    }

    private static void assertChosen(byte[] params, int version) {
        int pos = 0;
        while (pos < params.length) {
            long[] id = QuicVarInt.decode(params, pos);
            pos += (int) id[1];
            long[] len = QuicVarInt.decode(params, pos);
            pos += (int) len[1];
            if (id[0] == 0x11) {
                assertEquals(version, ByteBuffer.wrap(params, pos, (int) len[0]).getInt());
                return;
            }

            pos += (int) len[0];
        }
        fail("version_information not sent");
    }

    private static byte[] replaceParameters(byte[] flight, boolean hello, byte[] params) {
        ByteBuffer source = ByteBuffer.wrap(flight);
        int messageLength = (flight[1] & 255) << 16 | (flight[2] & 255) << 8 | flight[3] & 255;
        if (hello) {
            source.position(38);
            int session = source.get() & 255;
            source.position(source.position() + session);
            int ciphers = source.getShort() & 65535;
            source.position(source.position() + ciphers);
            int compression = source.get() & 255;
            source.position(source.position() + compression);
        } else {
            source.position(4);
        }
        int extensionsOffset = source.position();
        int extensionsLength = source.getShort() & 65535;
        int end = source.position() + extensionsLength;
        ByteArrayOutputStream extensions = new ByteArrayOutputStream();

        while (source.position() < end) {
            int type = source.getShort() & 65535;
            int length = source.getShort() & 65535;
            byte[] value = new byte[length];
            source.get(value);
            if (type == 0x39) {
                if (params == null) {
                    continue;
                }
                value = params;
            }
            extensions.writeBytes(ByteBuffer.allocate(4).putShort((short) type).putShort((short) value.length).array());
            extensions.writeBytes(value);
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(Arrays.copyOf(flight, extensionsOffset));
        out.writeBytes(ByteBuffer.allocate(2).putShort((short) extensions.size()).array());
        out.writeBytes(extensions.toByteArray());
        out.writeBytes(Arrays.copyOfRange(flight, messageLength + 4, flight.length));
        byte[] result = out.toByteArray();
        int newLength = messageLength + extensions.size() - extensionsLength;
        result[1] = (byte) (newLength >>> 16);
        result[2] = (byte) (newLength >>> 8);
        result[3] = (byte) newLength;
        return result;
    }
}
