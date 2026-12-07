/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.math.BigInteger;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.util.BitSet;
import java.util.Date;
import javax.security.auth.x500.X500Principal;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class QuicCertificateSignaturesTest {
    private static KeyPair rsa;
    private static KeyPair ec;

    @BeforeAll
    static void generateKeys() throws Exception {
        rsa = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        ec = generator.generateKeyPair();
    }

    @Test
    public void weakSignaturesAndTrustAnchorBoundary() throws Exception {
        X509Certificate legacy = certificate("server", rsa, "ca", rsa, "SHA1withRSA");
        X509Certificate strong = certificate("server", rsa, "ca", rsa, "SHA256withRSA");
        X509Certificate root = certificate("ca", rsa, "ca", rsa, "SHA1withRSA");
        assertEquals(0, rank(0x0401, legacy));
        assertTrue(rank(0x0201, legacy) > 0);
        assertTrue(rank(0x0201, strong) > rank(0x0201, legacy));
        assertEquals(QuicCertificateSignatures.PREFERRED, rank(0x0401, strong, root));
        assertEquals(0, rank(0x0401, certificate("ca", ec, "ca", rsa, "SHA1withRSA")));
        assertEquals(0, rank(0x0101, certificate("server", rsa, "ca", rsa, "MD5withRSA")));
    }

    @Test
    public void ecdsaAndPssMatchIssuerKey() throws Exception {
        X509Certificate root = certificate("ca", ec, "ca", ec, "SHA256withECDSA");
        X509Certificate leaf = certificate("server", rsa, "ca", ec, "SHA256withECDSA");
        assertEquals(QuicCertificateSignatures.PREFERRED, rank(0x0403, leaf, root));
        assertTrue(rank(0x0401, leaf, root) < QuicCertificateSignatures.PREFERRED);
        X509Certificate rsaRoot = certificate("ca", rsa, "ca", rsa, "SHA256withRSA");
        X509Certificate pss = certificate("server", ec, "ca", rsa, "SHA256withRSAandMGF1");
        assertEquals(QuicCertificateSignatures.PREFERRED, rank(0x0804, pss, rsaRoot));
        assertTrue(rank(0x0809, pss, rsaRoot) < QuicCertificateSignatures.PREFERRED);
    }

    private static int rank(int scheme, X509Certificate... chain) {
        BitSet offered = new BitSet();
        offered.set(scheme);
        return QuicCertificateSignatures.rank(chain, offered);
    }

    private static X509Certificate certificate(String subject, KeyPair key, String issuer, KeyPair signer, String algorithm) throws Exception {
        var builder = new JcaX509v3CertificateBuilder(new X500Principal("CN=" + issuer), BigInteger.ONE, new Date(0), new Date(2208988800000L), new X500Principal("CN=" + subject), key.getPublic());
        var provider = new org.bouncycastle.jce.provider.BouncyCastleProvider();
        return new JcaX509CertificateConverter().getCertificate(builder.build(new JcaContentSignerBuilder(algorithm).setProvider(provider).build(signer.getPrivate())));
    }
}
