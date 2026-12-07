/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.io.ByteArrayInputStream;
import java.math.BigInteger;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.Date;
import java.util.Locale;
import javax.security.auth.x500.X500Principal;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.codec.MD5;
import org.bouncycastle.asn1.DEROctetString;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
@Tag("tls-without-icu")
public class SslUtilsTest {
    private static KeyPair identityKey;

    @Test
    public void cerTest() throws Exception {
        X509Certificate[] cer = SslUtils.toX509Certificates(ResourcesUtils.getResourceAsStream("ssl/ca/server.crt"));
        assert StringUtils.equals(MD5.encodeMD5(cer[0].getPublicKey().getEncoded()), "e2c2b22bf508fcd051a3895e4d3766a3");
    }

    @BeforeAll
    public static void verifyRuntimeProfile() throws Exception {
        boolean available = SslUtilsTest.class.getResource("/com/ibm/icu/text/IDNA.class") != null;
        assertEquals(!Boolean.getBoolean("neta.test.withoutIcu"), available, "unexpected optional dependency on runtime classpath");

        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        identityKey = generator.generateKeyPair();
    }

    @Test
    public void dnsNamesMatchWholeLabelsAndIgnoreAsciiCase() throws Exception {
        assertTrue(matchesDns("WWW.Example.com", "www.example.COM"));
        assertTrue(matchesDns("www.example.com.", "www.example.com"));
        assertTrue(matchesDns("www.example.com\u3002", "www.example.com"));
        assertTrue(matchesDns("localhost", "localhost"));

        assertFalse(matchesDns("www.example.com.evil", "www.example.com"));
        assertFalse(matchesDns("evil-example.com", "example.com"));
    }

    @Test
    public void wildcardMatchesExactlyOneWholeLeftmostLabel() throws Exception {
        assertTrue(matchesDns("www.example.com", "*.example.com"));
        assertTrue(matchesDns("xn--bcher-kva.example.com", "*.example.com"));

        assertFalse(matchesDns("example.com", "*.example.com"));
        assertFalse(matchesDns("a.b.example.com", "*.example.com"));
        assertFalse(matchesDns(".example.com", "*.example.com"));
        assertFalse(matchesDns("www.example.com", "w*.example.com"));
        assertFalse(matchesDns("www.example.com", "*.*.com"));
        assertFalse(matchesDns("www.example.com", "www.*.com"));
        assertFalse(matchesDns("www.example.com", "*"));
    }

    @Test
    public void internationalReferenceUsesAsciiLabels() throws Exception {
        assertTrue(matchesDns("b\u00fccher.example", "xn--bcher-kva.example"));
        assertTrue(matchesDns("中国.中国", "xn--fiqs8s.xn--fiqs8s"));

        assertFalse(matchesDns("b\u00fccher.example", "bucher.example"));
        assertFalse(matchesDns("b\u00fccher.example", "b\u00fccher.example"));
    }

    @Test
    public void sharpSReferenceDoesNotAuthorizeTheSsDomain() throws Exception {
        assertFalse(matchesDns("fa\u00df.example", "fass.example"));
    }

    @Test
    public void sharpSReferenceMatchesItsOwnALabel() throws Exception {
        assertTrue(matchesDns("fa\u00df.example", "xn--fa-hia.example"));
    }

    @Test
    public void finalSigmaReferenceDoesNotAuthorizeTheOrdinarySigmaDomain() throws Exception {
        assertFalse(matchesDns("\u03c2.example", "xn--4xa.example"));
    }

    @Test
    public void finalSigmaReferenceMatchesItsOwnALabel() throws Exception {
        assertTrue(matchesDns("\u03c2.example", "xn--3xa.example"));
    }

    @Test
    public void explicitALabelsPreserveTheModernIdentityDistinctions() throws Exception {
        assertTrue(matchesDns("xn--fa-hia.example", "xn--fa-hia.example"));
        assertTrue(matchesDns("XN--FA-HIA.example", "xn--fa-hia.example"));
        assertFalse(matchesDns("xn--fa-hia.example", "fass.example"));
        assertTrue(matchesDns("xn--3xa.example", "xn--3xa.example"));
        assertFalse(matchesDns("xn--3xa.example", "xn--4xa.example"));
    }

    @Test
    public void comparisonDoesNotDependOnDefaultLocale() throws Exception {
        Locale original = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            assertTrue(matchesDns("IDENTITY.EXAMPLE", "identity.example"));
        } finally {
            Locale.setDefault(original);
        }
    }

    @Test
    public void malformedNamesDoNotMatch() throws Exception {
        X509Certificate certificate = certificate(new GeneralName(GeneralName.dNSName, "www.example.com"));
        for (String malformed : new String[] { null, "", ".", "a..example", "example..", "a example", "a\u0000.example", "*.example", "-a.example", "a_.example", "_a.example", "a-.example", "local(host)", "a".repeat(64) + ".example", ("a".repeat(63) + ".").repeat(4) + "a" }) {
            assertFalse(JsseUtils.matchesCertificateIdentity(certificate, malformed), malformed);
            if (malformed != null) {
                assertFalse(matchesDns(malformed, malformed), malformed);
            }
        }
    }

    @Test
    public void ipIdentityCannotUseDnsNameOrResolveAHost() throws Exception {
        assertFalse(matchesDns("127.0.0.1", "127.0.0.1"));
        assertFalse(matchesDns("::1", "::1"));
        assertFalse(matchesIp("localhost", new byte[] { 127, 0, 0, 1 }));
        assertFalse(matchesDns("127.0.0.1", "localhost"));
        assertFalse(matchesIp("127.0.0.1", new byte[] { 127, 0, 0, 2 }));
    }

    @Test
    public void ipIdentitiesMatchEncodedAddressesAndRejectMalformedReferences() throws Exception {
        byte[] ipv4 = new byte[] { 127, 0, 0, 1 };
        byte[] ipv6 = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 };
        byte[] mapped = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, -1, -1, 127, 0, 0, 1 };

        assertTrue(matchesIp("127.0.0.1", ipv4));
        assertTrue(matchesIp("[::1]", ipv6));
        assertTrue(matchesIp("0:0:0:0:0:0:0:1", ipv6));
        assertFalse(matchesIp("::2", ipv6));
        assertFalse(matchesIp("::::", ipv6));

        for (String malformed : new String[] { "256.0.0.1", "127.1", "127.0.0.01", "127.0.0.1." }) {
            assertFalse(matchesIp(malformed, ipv4), malformed);
        }

        assertFalse(matchesIp("127.0.0.1", mapped));
        assertFalse(matchesIp("::ffff:127.0.0.1", ipv4));
        assertTrue(matchesIp("::ffff:127.0.0.1", mapped));
        assertTrue(matchesIp("0:0:0:0:0:ffff:7f00:1", mapped));
    }

    private static boolean matchesDns(String reference, String presented) throws Exception {
        return JsseUtils.matchesCertificateIdentity(certificate(new GeneralName(GeneralName.dNSName, presented)), reference);
    }

    private static boolean matchesIp(String reference, byte[] presented) throws Exception {
        return JsseUtils.matchesCertificateIdentity(certificate(new GeneralName(GeneralName.iPAddress, new DEROctetString(presented))), reference);
    }

    private static X509Certificate certificate(GeneralName name) throws Exception {
        // Exercise the public matcher against JDK-parsed certificates, including encoded IP SAN widths.
        X500Principal subject = new X500Principal("CN=identity.invalid");
        JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(subject, BigInteger.ONE, Date.from(Instant.parse("2020-01-01T00:00:00Z")), Date.from(Instant.parse("2040-01-01T00:00:00Z")), subject, identityKey.getPublic());
        builder.addExtension(Extension.subjectAlternativeName, false, new GeneralNames(name));
        byte[] encoded = builder.build(new JcaContentSignerBuilder("SHA256withRSA").build(identityKey.getPrivate())).getEncoded();
        return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(new ByteArrayInputStream(encoded));
    }
}
