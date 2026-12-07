/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ClientCertificateRequestTest {
    @ParameterizedTest
    @CsvSource({ "03020080", "0303078000" })
    void rejectsRedundantTrailingZeroBitsInKeyUsage(String hex) {
        byte[] usage = HexFormat.of().parseHex(hex);
        int filterLength = 8 + usage.length;
        int extensionsLength = 8 + 6 + filterLength;
        ByteBuffer message = ByteBuffer.allocate(7 + extensionsLength);
        message.putInt(0x0d000003 + extensionsLength).put((byte) 0).putShort((short) extensionsLength);
        message.put(HexFormat.of().parseHex("000d0004000208040030")).putShort((short) (filterLength + 2));
        message.putShort((short) filterLength).put(HexFormat.of().parseHex("050603551d0f")).putShort((short) usage.length).put(usage);
        assertEquals(50, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> ClientCertificateRequest.parse(message.array()))));
    }

    @ParameterizedTest
    @CsvSource({ "'',109", "000d00020000,50", "000d0003000108,50", "000d000400020804000d000400020804,47", "00330000,47", "000d00040002080400150000,47", "000d00040002080400110009000702000400000000,47", "002f00020000,50", "002f00050003000100,50", "00300003000100,50", "00300010000e050603551d0f0000050603551d25,50", "003000120010050603551d0f0000050603551d0f0000,47", "0030000c000a050603551d0f00020300,50", "003000120010050603551d25000830060604551d2500,47", "0030000a00080406028001000100,50" })
    void checksRequestExtensions(String hex, int alert) {
        byte[] extensions = HexFormat.of().parseHex(hex);
        byte[] encoded = ByteBuffer.allocate(7 + extensions.length).putInt(0x0d000003 + extensions.length).put((byte) 0).putShort((short) extensions.length).put(extensions).array();
        assertEquals(alert, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> ClientCertificateRequest.parse(encoded))));
    }
}
