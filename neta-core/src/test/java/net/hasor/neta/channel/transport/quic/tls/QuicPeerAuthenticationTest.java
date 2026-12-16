/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.ByteArrayOutputStream;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class QuicPeerAuthenticationTest {
    @Test
    public void certificateAlertHandlesWrappedAndCyclicCauses() {
        var revoked = new java.security.cert.CertificateRevokedException(new java.util.Date(), java.security.cert.CRLReason.KEY_COMPROMISE, new javax.security.auth.x500.X500Principal("CN=issuer"), java.util.Map.of());
        assertEquals(44, QuicTlsAlertException.forHandshakeFailure(new CertificateException(revoked)));
        CertificateException first = new CertificateException("policy");
        CertificateException second = new CertificateException(first);
        first.initCause(second);
        assertEquals(42, QuicTlsAlertException.forHandshakeFailure(first));
        assertEquals(-1, QuicTlsAlertException.forHandshakeFailure(new IllegalStateException(revoked)));
    }

    @Test
    public void quicHelloRequiresEmptyLegacySessionId() throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] clientHello = client.generateClientHello();
        int lengthIndex = 4 + 2 + 32;
        assertEquals(0, clientHello[lengthIndex]);
        QuicTlsEngine rejectingServer = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        QuicException error = assertThrows(QuicException.class, () -> rejectingServer.processClientHello(withSessionId(clientHello, lengthIndex)));
        assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, error.getErrorCode());

        assertTrue(server.processClientHello(clientHello));
        byte[] serverHello = server.getServerHelloBytes();
        assertEquals(0, serverHello[lengthIndex]);
        QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(withSessionId(serverHello, lengthIndex)));
        assertEquals(47, QuicTlsAlertException.forHandshakeFailure(alert));
    }

    @ParameterizedTest
    @CsvSource({ "missing-modes,109", "empty-modes,50", "truncated-modes,50", "psk-not-last,47", "early-data-without-psk,109", "early-data-body,50", "empty-identities,50", "truncated-identity,50", "empty-binders,50", "short-binder,50", "extra-binder,47", "unknown-ticket,0", "unknown-mode,0", "psk-only,40" })
    public void checksPskOfferBeforeCertificateFallback(String scenario, int alert) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        String identity = "000700014100000000";
        String binder = "002120" + "00".repeat(32);
        String psk = switch (scenario) {
            case "empty-identities" -> "0000" + binder;
            case "truncated-identity" -> "000700054100000000" + binder;
            case "empty-binders" -> identity + "0000";
            case "short-binder" -> identity + "00201f" + "00".repeat(31);
            case "extra-binder" -> identity + "0042" + ("20" + "00".repeat(32)).repeat(2);
            default -> identity + binder;
        };
        byte[] hello = client.generateClientHello();
        hello = replaceHelloExtension(hello, clientExtensionsOffset(hello), 45, "omit");
        if (scenario.equals("psk-only")) {
            hello = replaceHelloExtension(hello, clientExtensionsOffset(hello), 10, "omit");
            hello = replaceHelloExtension(hello, clientExtensionsOffset(hello), 51, "omit");
        }
        if (!scenario.equals("missing-modes")) {
            String modes = switch (scenario) {
                case "empty-modes" -> "00";
                case "truncated-modes" -> "0201";
                case "unknown-mode" -> "017e";
                default -> "0101";
            };
            hello = appendClientExtension(hello, 45, modes);
        }
        hello = appendClientExtension(hello, 42, scenario.equals("early-data-body") ? "00" : "");
        if (!scenario.equals("early-data-without-psk")) {
            hello = appendClientExtension(hello, 41, psk);
        }
        if (scenario.equals("psk-not-last")) {
            hello = appendClientExtension(hello, 0x7a7a, "");
        }
        byte[] offer = hello;
        if (alert == 0) {
            assertTrue(server.processClientHello(offer));
            assertNotNull(server.getHandshakeBytes());
        } else {
            assertEquals(alert, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(offer))));
            assertNull(server.getServerHelloBytes());
        }
    }

    private static byte[] appendClientExtension(byte[] hello, int type, String hex) {
        int offset = clientExtensionsOffset(hello);
        byte[] body = java.util.HexFormat.of().parseHex(hex);
        byte[] result = Arrays.copyOf(hello, hello.length + 4 + body.length);
        java.nio.ByteBuffer fields = java.nio.ByteBuffer.wrap(result);
        fields.putShort(offset, (short) (result.length - offset - 2));
        fields.position(hello.length);
        fields.putShort((short) type).putShort((short) body.length).put(body);
        setHelloLength(result);
        return result;
    }

    @ParameterizedTest
    @CsvSource({ "context,47", "empty,50", "shortList,50", "longList,50", "noExtensionsLength,50", "shortExtension,50", "unsolicited,110", "contextExtension,47", "oidFilters,47", "authorities,47", "trailingDer,42" })
    public void serverCertificateVectorsRequireExactBoundaries(String change, int expectedAlert) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = serverHello(client);
        byte[] original = server.getHandshakeBytes();
        int cert = 4 + ((original[1] & 255) << 16 | (original[2] & 255) << 8 | original[3] & 255);
        int oldBody = ((original[cert + 1] & 255) << 16) | ((original[cert + 2] & 255) << 8) | original[cert + 3] & 255;
        byte[] der = QuicTlsTestSupport.certificate()[0].getEncoded();
        ByteArrayOutputStream entry = new ByteArrayOutputStream();
        int derSize = der.length + ("trailingDer".equals(change) ? 1 : 0);
        entry.write(derSize >> 16);
        entry.write(derSize >> 8);
        entry.write(derSize);
        entry.writeBytes(der);
        if ("trailingDer".equals(change)) {
            entry.write(0);
        }
        byte[] extensions = switch (change) {
            case "shortExtension" -> new byte[] { 0, 5, 0 };
            case "unsolicited" -> new byte[] { 0, 5, 0, 0 };
            case "oidFilters" -> new byte[] { 0, 48, 0, 2, 0, 0 };
            case "authorities" -> new byte[] { 0, 47, 0, 0 };
            case "contextExtension" -> new byte[] { 0, 16, 0, 0 };
            default -> new byte[0];
        };
        if (!"noExtensionsLength".equals(change)) {
            entry.write(0);
            entry.write(extensions.length);
            entry.writeBytes(extensions);
        }
        byte[] list = "empty".equals(change) ? new byte[0] : entry.toByteArray();
        int length = list.length + ("shortList".equals(change) ? -1 : "longList".equals(change) ? 1 : 0);
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.write("context".equals(change) ? 1 : 0);
        if ("context".equals(change)) {
            body.write(7);
        }
        body.write(length >> 16);
        body.write(length >> 8);
        body.write(length);
        body.writeBytes(list);
        ByteArrayOutputStream flight = new ByteArrayOutputStream();
        flight.write(original, 0, cert + 1);
        flight.write(body.size() >> 16);
        flight.write(body.size() >> 8);
        flight.write(body.size());
        flight.writeBytes(body.toByteArray());
        flight.write(original, cert + 4 + oldBody, original.length - cert - 4 - oldBody);
        if (expectedAlert == 42) {
            assertThrows(CertificateException.class, () -> client.processServerHandshakeMessages(flight.toByteArray()));
        } else {
            QuicTlsAlertException failure = assertThrows(QuicTlsAlertException.class, () -> client.processServerHandshakeMessages(flight.toByteArray()));
            assertEquals(expectedAlert, QuicTlsAlertException.forHandshakeFailure(failure));
        }
        assertNull(client.getClientAppTrafficSecret());
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 3 })
    public void legacyHelloVersionDoesNotSelectNegotiatedVersion(int minor) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] clientHello = client.generateClientHello().clone();
        assertEquals(3, clientHello[4]);
        assertEquals(3, clientHello[5]);
        clientHello[5] = (byte) minor;
        if (minor == 0) {
            QuicTlsEngine rejectingServer = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
            assertEquals(70, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> rejectingServer.processClientHello(clientHello))));
            clientHello[5] = 3;
            assertTrue(server.processClientHello(clientHello));
        } else {
            assertTrue(server.processClientHello(clientHello));
        }
        byte[] serverHello = server.getServerHelloBytes().clone();
        assertEquals(3, serverHello[4]);
        assertEquals(3, serverHello[5]);
        serverHello[5] = (byte) minor;
        if (minor == 0) {
            assertEquals(70, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(serverHello))));
        } else {
            assertTrue(client.processServerHello(serverHello));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 2 })
    public void rejectsInvalidClientCompressionMethods(int count) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] hello = client.generateClientHello();
        int suites = 4 + 2 + 32 + 1;
        int methods = suites + 2 + ((hello[suites] & 255) << 8) + (hello[suites + 1] & 255);
        assertEquals(1, hello[methods]);
        assertEquals(0, hello[methods + 1]);
        byte[] changed = new byte[hello.length + count - 1];
        System.arraycopy(hello, 0, changed, 0, methods);
        changed[methods] = (byte) count;
        if (count == 1) {
            changed[methods + 1] = 1;
        }
        System.arraycopy(hello, methods + 2, changed, methods + 1 + count, hello.length - methods - 2);
        setHelloLength(changed);
        QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(changed));
        assertEquals(47, QuicTlsAlertException.forHandshakeFailure(alert));
    }

    @Test
    public void rejectsNonzeroServerCompressionMethod() throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        byte[] hello = server.getServerHelloBytes().clone();
        int method = 4 + 2 + 32 + 1 + 2;
        assertEquals(0, hello[method]);
        hello[method] = 1;
        QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(hello));
        assertEquals(47, QuicTlsAlertException.forHandshakeFailure(alert));
    }

    @Test
    public void noSharedCipherSuiteProducesHandshakeFailure() throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] hello = client.generateClientHello();
        // The ClientHello now offers AES-128-GCM and ChaCha20-Poly1305; rewrite the list to
        // contain only TLS_AES_256_GCM_SHA384, which this stack does not implement.
        int listLength = 4 + 2 + 32 + 1;
        for (int i = 0; i < 2; i++) {
            hello[listLength + 2 + i * 2] = 0x13;
            hello[listLength + 3 + i * 2] = 0x02;
        }
        QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(hello));
        assertEquals(40, QuicTlsAlertException.forHandshakeFailure(alert));
    }

    @Test
    public void unofferedServerCipherSuiteProducesIllegalParameter() throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        byte[] hello = server.getServerHelloBytes().clone();
        int suite = 4 + 2 + 32 + 1;
        hello[suite + 1] = 2;
        QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(hello));
        assertEquals(47, QuicTlsAlertException.forHandshakeFailure(alert));
    }

    @ParameterizedTest
    @CsvSource({ "002b00020304,0,47", "00100000,0,47", "fefe0000,0,110", "00,0,50", "fefe00010000,2,50", "00330002,0,50" })
    public void rejectsInvalidServerHelloExtension(String encoded, int excessBytes, int expectedAlert) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        byte[] original = server.getServerHelloBytes();
        byte[] extension = java.util.HexFormat.of().parseHex(encoded);
        byte[] hello = Arrays.copyOf(original, original.length + extension.length);
        System.arraycopy(extension, 0, hello, original.length, extension.length);
        int extensions = 4 + 2 + 32 + 1 + 2 + 1;
        int length = hello.length - extensions - 2 - excessBytes;
        hello[extensions] = (byte) (length >>> 8);
        hello[extensions + 1] = (byte) length;
        setHelloLength(hello);
        QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(hello));
        assertEquals(expectedAlert, QuicTlsAlertException.forHandshakeFailure(alert));
        assertNull(client.getClientHandshakeKeys());
    }

    @ParameterizedTest
    @ValueSource(strings = { "0000", "0004000130", "00020000", "00050003300000" })
    public void rejectsMalformedClientAuthorityNames(String encoded) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] hello = appendClientExtension(client.generateClientHello(), 47, encoded);
        assertEquals(50, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(hello))));
        assertNull(server.getServerHandshakeKeys());
    }

    @ParameterizedTest
    @CsvSource({ "0,70", "1,50", "2,70" })
    public void legacyClientHelloWithOptionalExtensionLength(int lengthBytes, int expectedAlert) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] original = client.generateClientHello();
        int extensions = clientExtensionsOffset(original);
        byte[] hello = Arrays.copyOf(original, extensions + lengthBytes);
        Arrays.fill(hello, extensions, hello.length, (byte) 0);
        setHelloLength(hello);
        assertEquals(expectedAlert, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(hello))));
        assertNull(server.getServerHandshakeKeys());
    }

    @ParameterizedTest
    @CsvSource({ "0,70", "1,50", "2,70" })
    public void legacyServerHelloWithOptionalExtensionLength(int lengthBytes, int expectedAlert) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        int cipher = 4 + 2 + 32 + 1;
        int extensions = cipher + 3;
        byte[] hello = Arrays.copyOf(server.getServerHelloBytes(), extensions + lengthBytes);
        hello[cipher] = (byte) 0xc0;
        hello[cipher + 1] = 0x2f;
        Arrays.fill(hello, extensions, hello.length, (byte) 0);
        setHelloLength(hello);
        assertEquals(expectedAlert, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(hello))));
        assertNull(client.getClientHandshakeKeys());
    }

    @ParameterizedTest
    @CsvSource({ "43,omit,70", "43,0303,47", "43,030400,50", "51,omit,109", "51,001d0002ff,50", "51,ffff000101,47", "51,001d000101,47" })
    public void rejectsInvalidServerHelloSelection(int extension, String replacement, int expectedAlert) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        byte[] hello = replaceHelloExtension(server.getServerHelloBytes(), 4 + 2 + 32 + 1 + 2 + 1, extension, replacement);
        QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(hello));
        assertEquals(expectedAlert, QuicTlsAlertException.forHandshakeFailure(alert));
        assertNull(client.getClientHandshakeKeys());
    }

    @ParameterizedTest
    @CsvSource({ "43,duplicate,47", "57,duplicate,47", "43,00,50", "43,03030400,50", "43,040304,50", "43,020303,70", "43,omit,70", "51,0004001d0001,50", "51,0001ff,50", "51,0005001d000101,47", "51,000001,50", "51,000affff000101ffff000102,47", "0,0000,50", "0,000400000261,50", "0,00080000016100000162,47", "0,0005000002612e,47", "0,0004000001ff,47", "0,000c0000093132372e302e302e31,47" })
    public void rejectsInvalidClientHelloSelection(int type, String replacement, int expectedAlert) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] original = client.generateClientHello();
        byte[] hello = replaceHelloExtension(original, clientExtensionsOffset(original), type, replacement);
        QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(hello));
        assertEquals(expectedAlert, QuicTlsAlertException.forHandshakeFailure(alert));
        assertNull(server.getClientHandshakeKeys());
    }

    @ParameterizedTest
    @CsvSource({ "true,x25519", "false,x25519", "true,p256-format", "true,p256-point", "false,p256-unoffered" })
    public void rejectsInvalidPeerKeyBeforeDerivingHandshakeKeys(boolean serverReceives, String share) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] original = client.generateClientHello();
        String entry = share.equals("x25519") ? "001d0020" + "00".repeat(32) : "00170041" + (share.equals("p256-format") ? "02" : "04") + "00".repeat(64);
        if (share.equals("p256-unoffered")) {
            // Use the valid P-256 generator point to isolate the group selection check.
            entry = "0017004104" + "6b17d1f2e12c4247f8bce6e563a440f277037d812deb33a0f4a13945d898c296" + "4fe342e2fe1a7f9b8ee7eb4a7c0f9e162bce33576b315ececbb6406837bf51f5";
        }
        if (serverReceives) {
            String vector = String.format("%04x", entry.length() / 2) + entry;
            byte[] hello = replaceHelloExtension(original, clientExtensionsOffset(original), 51, vector);
            assertEquals(47, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(hello))));
            assertNull(server.getClientHandshakeKeys());
            assertNull(server.getServerHelloBytes());
        } else {
            assertTrue(server.processClientHello(original));
            byte[] hello = replaceHelloExtension(server.getServerHelloBytes(), 4 + 2 + 32 + 1 + 2 + 1, 51, entry);
            assertEquals(47, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(hello))));
            assertNull(client.getClientHandshakeKeys());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 10, 13, 51 })
    public void certificateHandshakeRequiresClientExtensions(int type) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] original = client.generateClientHello();
        byte[] hello = replaceHelloExtension(original, clientExtensionsOffset(original), type, "omit");
        QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(hello));
        assertEquals(109, QuicTlsAlertException.forHandshakeFailure(alert));
        assertNull(server.getClientHandshakeKeys());
    }

    @Test
    public void acceptsClientHelloWithUnknownAndSupportedVersions() throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] original = client.generateClientHello();
        assertTrue(server.processClientHello(replaceHelloExtension(original, clientExtensionsOffset(original), 43, "047a7a0304")));
    }

    @ParameterizedTest
    @CsvSource({ "00020403,40", "00020401,40", "0000,50", "0003080400,50", "00040804,50" })
    public void rejectsIncompatibleOrMalformedSignatureOffer(String offer, int expectedAlert) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] original = client.generateClientHello();
        byte[] hello = replaceHelloExtension(original, clientExtensionsOffset(original), 13, offer);
        QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(hello));
        assertEquals(expectedAlert, QuicTlsAlertException.forHandshakeFailure(alert));
        assertNull(server.getClientHandshakeKeys());
    }

    @ParameterizedTest
    @CsvSource({ "signature,51", "unoffered,47", "wrongKey,47", "length,50" })
    public void invalidCertificateVerifyRaisesTlsAlert(String change, int expectedAlert) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = serverHello(client);
        byte[] flight = server.getHandshakeBytes();
        for (int pos = 0; pos < flight.length; ) {
            int length = ((flight[pos + 1] & 255) << 16) | ((flight[pos + 2] & 255) << 8) | (flight[pos + 3] & 255);
            if (flight[pos] == 15) {
                switch (change) {
                    case "signature" -> flight[pos + 4 + length - 1] ^= 1;
                    case "unoffered" -> flight[pos + 5] = 5;
                    case "wrongKey" -> {
                        flight[pos + 4] = 4;
                        flight[pos + 5] = 3;
                    }
                    case "length" -> flight[pos + 7] ^= 1;
                    default -> fail(change);
                }
                QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> client.processServerHandshakeMessages(flight));
                assertEquals(expectedAlert, QuicTlsAlertException.forHandshakeFailure(alert));
                assertNull(client.getClientAppTrafficSecret());
                return;
            }
            pos += 4 + length;
        }
        fail("server flight lacked CertificateVerify");
    }

    @ParameterizedTest
    @CsvSource({ "'',47", "00330002001d,47", "003300027a7a,47", "0033000100,50", "002c00020000,50", "002900020000,47", "002c0003000200,50", "002c0003000101002c0003000102,47", "003300020017003300020017,47" })
    public void clientRejectsInvalidHelloRetryRequest(String extensions, int expected) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        client.generateClientHello();
        byte[] request = helloRetryRequest(extensions);
        assertEquals(expected, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(request))));
        assertNull(client.getClientHandshakeKeys());
        assertNull(client.takeRetryClientHello());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void clientRetriesOnceAndPreservesOriginalHello(boolean changeGroup) throws Exception {
        SslCertConfig config = QuicTlsTestSupport.clientConfig();
        QuicTlsEngine client = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null, true, "localhost");
        byte[] first = client.generateClientHello();
        config.setAppProtocol(new String[] { "later-configuration" });
        byte[] request = helloRetryRequest("002c00050003010203" + (changeGroup ? "003300020017" : ""));
        assertTrue(client.processServerHello(request));
        assertNull(client.getClientHandshakeKeys());
        byte[] second = client.takeRetryClientHello();
        byte[] expected = appendClientExtension(first, 44, "0003010203");
        if (changeGroup) {
            int offset = clientExtensionsOffset(second);
            byte[] expectedOther = replaceHelloExtension(expected, offset, 51, "omit");
            assertArrayEquals(expectedOther, replaceHelloExtension(second, offset, 51, "omit"));
            java.nio.ByteBuffer fields = java.nio.ByteBuffer.wrap(second);
            fields.position(offset + 2);
            while (fields.hasRemaining()) {
                int type = Short.toUnsignedInt(fields.getShort());
                int length = Short.toUnsignedInt(fields.getShort());
                if (type == 51) {
                    assertEquals(71, length);
                    assertEquals(69, Short.toUnsignedInt(fields.getShort()));
                    assertEquals(23, Short.toUnsignedInt(fields.getShort()));
                    assertEquals(65, Short.toUnsignedInt(fields.getShort()));
                    assertEquals(4, fields.get());
                    break;
                }
                fields.position(fields.position() + length);
            }
        } else {
            assertArrayEquals(expected, second);
        }
        assertEquals(10, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(request))));
        assertNull(client.takeRetryClientHello());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void finalServerShareMustMatchRetriedOffer(boolean requestP256) throws Exception {
        var client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        byte[] original = client.generateClientHello();
        String retryExtensions = requestP256 ? "003300020017" : "002c00050003010203";
        assertTrue(client.processServerHello(helloRetryRequest(retryExtensions)));
        assertNotNull(client.takeRetryClientHello());
        // This server uses a genuine X25519 share from the original offer.
        var server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        assertTrue(server.processClientHello(original));
        byte[] finalHello = server.getServerHelloBytes();
        if (requestP256) {
            assertEquals(47, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> client.processServerHello(finalHello))));
            assertNull(client.getClientHandshakeKeys());
            assertNull(client.getServerHandshakeKeys());
        } else {
            assertTrue(client.processServerHello(finalHello));
            assertNotNull(client.getClientHandshakeKeys());
            assertNotNull(client.getServerHandshakeKeys());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "valid", "empty-share", "changed-random", "changed-sni", "early-data", "new-extension", "new-psk", "changed-psk", "aged-psk" })
    public void serverChecksSecondClientHelloBeforeDerivingKeys(String change) throws Exception {
        QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        byte[] second = client.generateClientHello();
        byte[] first = replaceHelloExtension(second, clientExtensionsOffset(second), 51, "0000");
        String psk = "000700016100000000002120" + "00".repeat(32);
        if (change.endsWith("-psk")) {
            first = replaceHelloExtension(first, clientExtensionsOffset(first), 45, "omit");
            second = replaceHelloExtension(second, clientExtensionsOffset(second), 45, "omit");
            first = appendClientExtension(first, 45, "0101");
            second = appendClientExtension(second, 45, "0101");
            if (!change.equals("new-psk")) {
                first = appendClientExtension(first, 41, psk);
            }
        }
        assertTrue(server.processClientHello(first));
        assertArrayEquals(helloRetryRequest("00330002001d"), server.getServerHelloBytes());
        assertEquals(0, server.getHandshakeBytes().length);
        assertNull(server.getServerHandshakeKeys());
        int offset = clientExtensionsOffset(second);
        byte[] retried = switch (change) {
            case "empty-share" -> first;
            case "changed-random" -> {
                second[6] ^= 1;
                yield second;
            }
            case "changed-sni" -> replaceHelloExtension(second, offset, 0, "omit");
            case "early-data" -> appendClientExtension(second, 42, "");
            case "new-extension" -> appendClientExtension(second, 0x7a7a, "");
            case "new-psk" -> appendClientExtension(second, 41, psk);
            case "changed-psk" -> appendClientExtension(second, 41, psk.replace("0161", "0162"));
            case "aged-psk" -> appendClientExtension(second, 41, psk.replace("6100000000", "6100000001"));
            default -> second;
        };
        if (change.equals("valid") || change.equals("aged-psk")) {
            assertTrue(server.processClientHello(retried));
            assertNotNull(server.getServerHandshakeKeys());
        } else {
            assertEquals(47, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(retried))));
            assertNull(server.getServerHandshakeKeys());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void serverRechecksClaimedTicketLifetimeBeforeCommittingRetriedHello(boolean expire) throws Exception {
        var clientConfig = QuicTlsTestSupport.clientConfig();
        var serverConfig = QuicTlsTestSupport.serverConfig();
        byte[] ticket = { 4, 1, 2 };
        byte[] secret = new byte[32];
        var clock = new java.util.concurrent.atomic.AtomicLong(System.nanoTime());
        long deadline = clock.get() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
        var client = QuicTlsTestSupport.engine(clientConfig, new QuicSoConfig(), null, true, "localhost");
        var server = QuicTlsTestSupport.engine(serverConfig, new QuicSoConfig(), null);
        try (var cache = new QuicResumptionCache(1, clock::getAndIncrement)) {
            client.setResumptionPeerPort(443);
            server.setResumptionLocalPort(443);
            server.setServerResumptionCache(cache);
            var chain = serverConfig.getCertChainDirect();
            cache.put(QuicVersion.VERSION_1, ticket, secret, 60, 0, serverConfig, "localhost", 443, "neta-quic-test", null, chain);
            QuicResumptionCache.CLIENT.put(QuicVersion.VERSION_1, ticket, secret, 60, 0, clientConfig, "localhost", 443, "neta-quic-test", chain, null);
            byte[] second = client.generateClientHello();
            byte[] first = replaceHelloExtension(second, clientExtensionsOffset(second), 51, "0000");
            var hash = java.security.MessageDigest.getInstance("SHA-256");
            hash.update(first, 0, first.length - 35);
            byte[] binder = QuicResumptionSecrets.binder(secret, hash.digest());
            System.arraycopy(binder, 0, first, first.length - binder.length, binder.length);
            assertTrue(server.processClientHello(first));
            assertTrue(server.isSessionResumed());
            byte[] retry = server.getServerHelloBytes();
            assertArrayEquals(helloRetryRequest("00330002001d"), retry);

            byte[] firstHash = hash.digest(first);
            hash.update(new byte[] { (byte) 254, 0, 0, 32 });
            hash.update(firstHash);
            hash.update(retry);
            hash.update(second, 0, second.length - 35);
            binder = QuicResumptionSecrets.binder(secret, hash.digest());
            System.arraycopy(binder, 0, second, second.length - binder.length, binder.length);
            // The first read admits the pending identity. The next read commits it after credential selection.
            clock.set(expire ? deadline - 1 : deadline - 2);
            assertTrue(server.processClientHello(second));
            assertEquals(!expire, server.isSessionResumed());
            assertNotNull(server.getServerHandshakeKeys());
        } finally {
            server.destroyResumptionSecret();
            client.destroyResumptionSecret();
        }
    }

    @Test
    public void retriedHelloCannotDropSelectedCompatibleTicket() throws Exception {
        var clientConfig = QuicTlsTestSupport.clientConfig();
        var serverConfig = QuicTlsTestSupport.serverConfig();
        byte[] ticket = { 3, 1, 4 };
        byte[] secret = new byte[32];
        var chain = serverConfig.getCertChainDirect();
        QuicTlsEngine client = QuicTlsTestSupport.engine(clientConfig, new QuicSoConfig(), null, true, "localhost");
        QuicTlsEngine server = QuicTlsTestSupport.engine(serverConfig, new QuicSoConfig(), null);
        try (QuicResumptionCache cache = new QuicResumptionCache(1)) {
            client.setResumptionPeerPort(443);
            server.setResumptionLocalPort(443);
            server.setServerResumptionCache(cache);
            cache.put(QuicVersion.VERSION_1, ticket, secret, 60, 0, serverConfig, "localhost", 443, "neta-quic-test", null, chain);
            QuicResumptionCache.CLIENT.put(QuicVersion.VERSION_1, ticket, secret, 60, 0, clientConfig, "localhost", 443, "neta-quic-test", chain, null);
            byte[] hello = client.generateClientHello();
            byte[] first = replaceHelloExtension(hello, clientExtensionsOffset(hello), 51, "0000");
            var transcript = java.security.MessageDigest.getInstance("SHA-256");
            transcript.update(first, 0, first.length - 35);
            byte[] binder = QuicResumptionSecrets.binder(secret, transcript.digest());
            System.arraycopy(binder, 0, first, first.length - binder.length, binder.length);
            assertTrue(server.processClientHello(first));
            assertTrue(server.isSessionResumed());
            assertArrayEquals(helloRetryRequest("00330002001d"), server.getServerHelloBytes());
            byte[] second = replaceHelloExtension(hello, clientExtensionsOffset(hello), 41, "omit");
            assertEquals(47, QuicTlsAlertException.forHandshakeFailure(assertThrows(QuicTlsAlertException.class, () -> server.processClientHello(second))));
            assertNull(server.getServerHandshakeKeys());
        } finally {
            server.destroyResumptionSecret();
            client.destroyResumptionSecret();
        }
    }

    private static byte[] helloRetryRequest(String extensions) {
        byte[] body = java.util.HexFormat.of().parseHex("002b00020304" + extensions);
        byte[] header = java.util.HexFormat.of().parseHex("020000000303cf21ad74e59a6111be1d8c021e65b891c2a211167abb8c5e079e09e2c8a8339c00130100");
        byte[] request = java.nio.ByteBuffer.allocate(header.length + 2 + body.length).put(header).putShort((short) body.length).put(body).array();
        setHelloLength(request);
        return request;
    }

    private static int clientExtensionsOffset(byte[] hello) {
        int suites = 4 + 2 + 32 + 1;
        int compression = suites + 2 + ((hello[suites] & 255) << 8) + (hello[suites + 1] & 255);
        return compression + 1 + (hello[compression] & 255);
    }

    private static byte[] replaceHelloExtension(byte[] original, int extensions, int type, String replacement) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(original, 0, extensions + 2);
        for (int pos = extensions + 2; pos < original.length; ) {
            int id = ((original[pos] & 255) << 8) | (original[pos + 1] & 255);
            int length = ((original[pos + 2] & 255) << 8) | (original[pos + 3] & 255);
            if (id != type) {
                out.write(original, pos, 4 + length);
            } else if (replacement.equals("duplicate")) {
                out.write(original, pos, 4 + length);
                out.write(original, pos, 4 + length);
            } else if (!replacement.equals("omit")) {
                byte[] value = java.util.HexFormat.of().parseHex(replacement);
                out.write(original, pos, 2);
                out.write(value.length >>> 8);
                out.write(value.length);
                out.writeBytes(value);
            }
            pos += 4 + length;
        }
        byte[] result = out.toByteArray();
        int length = result.length - extensions - 2;
        result[extensions] = (byte) (length >>> 8);
        result[extensions + 1] = (byte) length;
        setHelloLength(result);
        return result;
    }

    private static byte[] withSessionId(byte[] hello, int lengthIndex) {
        byte[] result = Arrays.copyOf(hello, hello.length + 1);
        System.arraycopy(hello, lengthIndex + 1, result, lengthIndex + 2, hello.length - lengthIndex - 1);
        result[lengthIndex] = 1;
        result[lengthIndex + 1] = 42;
        setHelloLength(result);
        return result;
    }

    private static void setHelloLength(byte[] result) {
        int bodyLength = result.length - 4;
        result[1] = (byte) (bodyLength >>> 16);
        result[2] = (byte) (bodyLength >>> 8);
        result[3] = (byte) bodyLength;
    }

    @Test
    public void trustedDnsNameCompletesHandshake() throws Exception {
        complete(QuicTlsTestSupport.clientConfig(), "127.0.0.1");
    }

    @Test
    public void trustedIpWithoutSniCompletesHandshake() throws Exception {
        SslCertConfig config = QuicTlsTestSupport.clientConfig();
        config.setSniHostName(null);
        complete(config, "127.0.0.1");
    }

    @Test
    public void trustedIpv6WithoutSniCompletesHandshake() throws Exception {
        SslCertConfig config = QuicTlsTestSupport.clientConfig();
        config.setSniHostName(null);
        complete(config, "::1");
    }

    @Test
    public void untrustedServerCannotProduceApplicationKeys() throws Exception {
        reject(new SslCertConfig(), "localhost");
    }

    @Test
    public void wrongDnsNameCannotProduceApplicationKeys() throws Exception {
        SslCertConfig config = QuicTlsTestSupport.clientConfig();
        config.setPeerHost("wrong.example");
        reject(config, "127.0.0.1");
    }

    @Test
    public void wrongIpCannotProduceApplicationKeys() throws Exception {
        SslCertConfig config = QuicTlsTestSupport.clientConfig();
        config.setSniHostName(null);
        reject(config, "127.0.0.2");
    }

    @Test
    public void absentReferenceIdentityCannotProduceApplicationKeys() throws Exception {
        SslCertConfig config = QuicTlsTestSupport.clientConfig();
        config.setSniHostName(null);
        reject(config, null);
    }

    @Test
    public void initializedTrustFactoryIsHonored() throws Exception {
        SslCertConfig config = new SslCertConfig();
        TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(trustStore());
        config.setTrustManagerFactory(factory);
        complete(config, "localhost");
    }

    @Test
    public void configuredTrustStoreIsHonored() throws Exception {
        SslCertConfig config = new SslCertConfig();
        config.setKeyStore(trustStore());
        complete(config, "localhost");
    }

    @Test
    public void emptyTrustManagersCannotFallBackToDefaults() {
        SslCertConfig config = new SslCertConfig();
        config.setTrustManagers(new TrustManager[0]);
        assertThrows(CertificateException.class, () -> QuicTlsTestSupport.engine(config, new QuicSoConfig(), null, true));
    }

    @Test
    public void trustManagerCannotReplaceStoredPeerChain() throws Exception {
        SslCertConfig config = QuicTlsTestSupport.clientConfig();
        X509TrustManager delegate = (X509TrustManager) config.getTrustManagers()[0];
        AtomicInteger checked = new AtomicInteger();
        config.setTrustManagers(new TrustManager[] { new X509TrustManager() {
            public void checkClientTrusted(X509Certificate[] chain, String type) throws CertificateException {
                throw new CertificateException("unexpected client authentication");
            }

            public void checkServerTrusted(X509Certificate[] chain, String type) throws CertificateException {
                assertEquals("UNKNOWN", type);
                delegate.checkServerTrusted(chain, type);
                checked.incrementAndGet();
                chain[0] = null;
            }

            public X509Certificate[] getAcceptedIssuers() {
                return delegate.getAcceptedIssuers();
            }
        } });
        QuicTlsEngine client = complete(config, "localhost");
        assertEquals(1, checked.get());
        assertArrayEquals(QuicTlsTestSupport.certificate(), client.getPeerCertChain());
    }

    private KeyStore trustStore() throws Exception {
        KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
        store.load(null, null);
        store.setCertificateEntry("quic", QuicTlsTestSupport.certificate()[0]);
        return store;
    }

    private QuicTlsEngine complete(SslCertConfig config, String host) throws Exception {
        config.setAppProtocol(new String[] { "neta-quic-test" });
        QuicTlsEngine client = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null, true, host);
        QuicTlsEngine server = serverHello(client);
        assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
        assertNotNull(client.getClientAppTrafficSecret());
        assertNotNull(client.clientHandshakeFlight());
        return client;
    }

    private void reject(SslCertConfig config, String host) throws Exception {
        config.setAppProtocol(new String[] { "neta-quic-test" });
        QuicTlsEngine client = QuicTlsTestSupport.engine(config, new QuicSoConfig(), null, true, host);
        QuicTlsEngine server = serverHello(client);
        assertThrows(CertificateException.class, () -> client.processServerHandshakeMessages(server.getHandshakeBytes()));
        assertNull(client.getClientAppTrafficSecret());
        assertNull(client.getServerAppTrafficSecret());
        assertNull(client.clientHandshakeFlight());
    }

    private QuicTlsEngine serverHello(QuicTlsEngine client) throws Exception {
        QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
        assertTrue(server.processClientHello(client.generateClientHello()));
        assertTrue(client.processServerHello(server.getServerHelloBytes()));
        return server;
    }
}
