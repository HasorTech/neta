/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.openssl;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CertificateIdentityTest {
    private X509Certificate certificate;

    @BeforeEach
    void loadCertificate() throws Exception {
        try (var input = this.getClass().getResourceAsStream("/identity.crt")) {
            this.certificate = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
        }
    }

    @Test
    void expectedSniIsLiteralEvenWhenTheCertificateHasAWildcard() throws Exception {
        var host = new CertificateIdentity("api.example.org");
        assertTrue(host.matches(this.certificate));
        assertTrue(host.matchesServerName("API.example.org."));
        assertFalse(host.matchesServerName("*.example.org"));
        assertFalse(host.matchesServerName("other.example.org"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "a.example.org", "WWW.Example.ORG.", "bücher.example", "xn--fa-hia.example", "127.0.0.1", "::1", "[::1]" })
    void matchesDnsOrIpSubjectAlternativeName(String host) throws Exception {
        assertTrue(new CertificateIdentity(host).matches(this.certificate));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "cn-only.example", "example.org", "a.b.example.org", ".example.org", "bad_.example.org", "faß.test", "fass.example" })
    void rejectsCommonNameInvalidLabelsAndLossyNameConversions(String host) throws Exception {
        assertFalse(new CertificateIdentity(host).matches(this.certificate));
    }

    @ParameterizedTest
    @ValueSource(strings = { "127.0.0.2", "127.0.0.01", "127.1", "127.0.0.256", "127.0.0.1.", "::ffff:127.0.0.1", "bad:host" })
    void neverMatchesAnIpAgainstDnsOrAnotherAddressFamily(String host) throws Exception {
        assertFalse(new CertificateIdentity(host).matches(this.certificate));
    }
}
