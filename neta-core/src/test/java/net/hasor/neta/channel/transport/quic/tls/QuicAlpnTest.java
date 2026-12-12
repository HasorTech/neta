/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import javax.net.ssl.SSLHandshakeException;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

public class QuicAlpnTest {
    private static final int ALERT_ILLEGAL_PARAMETER       = 47;
    private static final int ALERT_DECODE_ERROR            = 50;
    private static final int ALERT_NO_APPLICATION_PROTOCOL = 120;

    @ParameterizedTest
    @CsvSource({ "002a0000,110", "7a7a0000,110", "002900020000,47", "002d00020101,47", "000d0000,47", "00320000,47", "002b00020304,47", "00330000,47", "000a00020000,50", "000a0003000100,50", "000a00040004001d,50" })
    public void encryptedExtensionsMustMatchMessageAndOffer(String extension, int alert) throws Exception {
        rejectSelection(alert, extensions(java.util.HexFormat.of().parseHex(extension)), "common");
    }

    @Test
    public void serverRejectsDisjointProtocols() throws Exception {
        SslCertConfig server = server("server-only");
        rejectServer(server, "client-only");
    }

    @Test
    public void serverDefaultCannotInventAgreement() throws Exception {
        SslCertConfig server = server("server-only");
        server.setDefaultAppProtocol("server-only");
        rejectServer(server, "client-only");
    }

    @Test
    public void selectorCannotChooseUnofferedProtocol() throws Exception {
        SslCertConfig server = server("common");
        server.setAppProtocolSelector((channel, offered) -> "invented");
        rejectServer(server, "common");
    }

    @Test
    public void selectorRejectionCannotFallBack() throws Exception {
        SslCertConfig server = server("common");
        server.setAppProtocolSelector((channel, offered) -> null);
        rejectServer(server, "common");
    }

    @Test
    public void serverRejectsMissingOffer() throws Exception {
        rejectServer(server("common"));
    }

    @Test
    public void opaqueProtocolOctetsRoundTripWithoutReplacement() throws Exception {
        String protocol = "quic-\u008a\u00ff";
        QuicTlsEngine client = client(protocol);
        QuicTlsEngine server = QuicTlsTestSupport.engine(server(protocol), new QuicSoConfig(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        assertTrue(client.processServerHello(server.getServerHelloBytes()));
        assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
        assertEquals(protocol, client.getNegotiatedAlpn());
        assertEquals(protocol, server.getNegotiatedAlpn());
    }

    @Test
    public void clientRejectsMissingSelection() throws Exception {
        rejectSelection(ALERT_NO_APPLICATION_PROTOCOL, extensions(new byte[] { 0, 0x39, 0, 0 }), "common");
    }

    @Test
    public void clientRejectsUnofferedSelection() throws Exception {
        rejectSelection(ALERT_NO_APPLICATION_PROTOCOL, extensions(alpn("other")), "common");
    }

    @Test
    public void clientRejectsDuplicateAlpnExtension() throws Exception {
        rejectSelection(ALERT_ILLEGAL_PARAMETER, extensions(alpn("common"), alpn("common")), "common");
    }

    @Test
    public void clientRejectsMultipleSelections() throws Exception {
        rejectSelection(ALERT_DECODE_ERROR, extensions(alpn("first", "second")), "first", "second");
    }

    @Test
    public void clientRejectsEmptySelectedProtocol() throws Exception {
        rejectSelection(ALERT_DECODE_ERROR, extensions(alpn("")), "common");
    }

    @Test
    public void clientRejectsTruncatedExtensionBody() throws Exception {
        byte[] extension = alpn("common");
        extension[3]++;
        rejectSelection(ALERT_DECODE_ERROR, extensions(extension), "common");
    }

    @Test
    public void invalidLocalProtocolCannotBeTruncated() throws Exception {
        for (String protocol : new String[] { "", "x".repeat(256), "\u0100" }) {
            assertThrows(IllegalArgumentException.class, () -> client(protocol).generateClientHello());
        }
    }

    @Test
    public void selectionMustMatchOriginalOfferNotMutatedConfiguration() throws Exception {
        SslCertConfig config = QuicTlsTestSupport.clientConfig();
        config.setAppProtocol(new String[] { "first" });
        QuicTlsEngine client = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null, true, "localhost");
        byte[] clientHello = client.generateClientHello();
        config.setAppProtocol(new String[] { "second" });
        rejectSelection(client, clientHello, ALERT_NO_APPLICATION_PROTOCOL, extensions(alpn("second")));
    }

    @Test
    public void serverRejectsDuplicateAlpnExtensions() throws Exception {
        rejectHello(alpn("common"), alpn("common"));
    }

    @Test
    public void serverRejectsEmptyProtocolAndEmptyList() throws Exception {
        rejectHello(alpn(""));
        rejectHello(alpn());
    }

    @Test
    public void serverRejectsTruncatedProtocolList() throws Exception {
        byte[] malformed = alpn("common");
        malformed[5]++;
        rejectHello(malformed);
    }

    @Test
    public void serverRejectsTrailingPartialExtensionHeader() throws Exception {
        rejectHello(alpn("common"), new byte[] { 0 });
    }

    @Test
    public void combinedClientExtensionsCannotOverflowUint16() throws Exception {
        String[] protocols = new String[256];
        Arrays.fill(protocols, "x".repeat(255));
        protocols[255] = "x".repeat(250);
        assertThrows(IllegalArgumentException.class, () -> client(protocols).generateClientHello());
    }

    @Test
    public void selectorCanChooseOfferedProtocolWithoutStaticList() throws Exception {
        SslCertConfig config = server();
        config.setAppProtocolSelector((channel, offered) -> offered.get(1));
        QuicTlsEngine client = client("first", "common");
        QuicTlsEngine server = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        assertTrue(client.processServerHello(server.getServerHelloBytes()));
        assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
        assertEquals("common", client.getNegotiatedAlpn());
    }

    private void rejectHello(byte[]... alpnExtensions) throws Exception {
        byte[] original = client("common").generateClientHello();
        ByteBuffer input = ByteBuffer.wrap(original);
        input.position(4 + 2 + 32);
        int sessionLength = input.get() & 255;
        input.position(input.position() + sessionLength);
        int cipherLength = input.getShort() & 65535;
        input.position(input.position() + cipherLength);
        int compressionLength = input.get() & 255;
        input.position(input.position() + compressionLength);
        int extensionLengthOffset = input.position();
        int extensionLength = input.getShort() & 65535;
        assertEquals(extensionLength, input.remaining());
        ByteArrayOutputStream extensionList = new ByteArrayOutputStream();
        while (input.hasRemaining()) {
            int start = input.position();
            int type = input.getShort() & 65535;
            int length = input.getShort() & 65535;
            input.position(input.position() + length);
            if (type != 16) {
                extensionList.write(original, start, 4 + length);
            }
        }
        for (byte[] extension : alpnExtensions)
            extensionList.write(extension);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        output.write(original, 0, extensionLengthOffset);
        write16(output, extensionList.size());
        extensionList.writeTo(output);
        byte[] hello = output.toByteArray();
        int length = hello.length - 4;
        hello[1] = (byte) (length >>> 16);
        hello[2] = (byte) (length >>> 8);
        hello[3] = (byte) length;
        QuicTlsEngine server = QuicTlsTestSupport.engine(server("common"), new QuicSoConfig(), null);
        assertThrows(SSLHandshakeException.class, () -> server.processClientHello(hello));
    }

    private void rejectServer(SslCertConfig config, String... offered) throws Exception {
        QuicTlsEngine client = client(offered);
        byte[] hello = client.generateClientHello();
        QuicTlsEngine server = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null);
        assertThrows(SSLHandshakeException.class, () -> server.processClientHello(hello));
    }

    private SslCertConfig server(String... protocols) throws Exception {
        SslCertConfig config = QuicTlsTestSupport.serverConfig();
        config.setAppProtocol(protocols);
        return config;
    }

    private QuicTlsEngine client(String... protocols) throws Exception {
        SslCertConfig config = QuicTlsTestSupport.clientConfig();
        config.setAppProtocol(protocols);
        return QuicTlsTestSupport.engine(config, new QuicSoConfig(), null, true, "localhost");
    }

    private void rejectSelection(int alertCode, byte[] replacementExtensions, String... offered) throws Exception {
        QuicTlsEngine client = client(offered);
        rejectSelection(client, client.generateClientHello(), alertCode, replacementExtensions);
    }

    private void rejectSelection(QuicTlsEngine client, byte[] clientHello, int alertCode, byte[] replacementExtensions) throws Exception {
        SslCertConfig config = server();
        config.setAppProtocolSelector((channel, offered) -> offered.get(0));
        QuicTlsEngine server = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null);
        assertTrue(server.processClientHello(clientHello));
        assertTrue(client.processServerHello(server.getServerHelloBytes()));

        byte[] flight = server.getHandshakeBytes();
        int extensionsLength = 4 + (ByteBuffer.wrap(flight).getInt() & 0xFFFFFF);
        ByteArrayOutputStream response = new ByteArrayOutputStream();
        response.write(replacementExtensions);
        response.write(flight, extensionsLength, flight.length - extensionsLength);

        QuicTlsAlertException failure = assertThrows(QuicTlsAlertException.class, () -> client.processServerHandshakeMessages(response.toByteArray()));
        assertEquals(alertCode, QuicTlsAlertException.forHandshakeFailure(failure));
        assertNull(client.clientHandshakeFlight());
    }

    private byte[] alpn(String... names) throws Exception {
        ByteArrayOutputStream list = new ByteArrayOutputStream();
        for (String name : names) {
            byte[] bytes = name.getBytes(StandardCharsets.ISO_8859_1);
            list.write(bytes.length);
            list.write(bytes);
        }
        ByteArrayOutputStream extension = new ByteArrayOutputStream();
        extension.write(0);
        extension.write(16);
        write16(extension, list.size() + 2);
        write16(extension, list.size());
        list.writeTo(extension);
        return extension.toByteArray();
    }

    private byte[] extensions(byte[]... extensions) throws Exception {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        for (byte[] extension : extensions)
            body.write(extension);
        ByteArrayOutputStream message = new ByteArrayOutputStream();
        message.write(8);
        message.write(0);
        write16(message, body.size() + 2);
        write16(message, body.size());
        body.writeTo(message);
        return message.toByteArray();
    }

    private void write16(ByteArrayOutputStream out, int value) {
        out.write(value >>> 8);
        out.write(value);
    }
}
