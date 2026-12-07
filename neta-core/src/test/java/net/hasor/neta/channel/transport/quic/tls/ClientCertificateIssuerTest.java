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
import java.util.HexFormat;
import javax.security.auth.x500.X500Principal;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClientCertificateIssuerTest {
    @Test
    void certificateWithoutIssuerCanMatchEcdsaOrPssSignature() throws Exception {
        KeyPairGenerator ecGenerator = KeyPairGenerator.getInstance("EC");
        ecGenerator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair ec = ecGenerator.generateKeyPair();
        KeyPair rsa = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        X509Certificate ecLeaf = certificate(rsa, ec, "SHA256withECDSA", "ca");
        X509Certificate pssLeaf = certificate(ec, rsa, "SHA256withRSAandMGF1", "ca");
        assertTrue(accepts(ecLeaf, 0x0403));
        byte[] request = HexFormat.of().parseHex("0d000013000010000d0004000208040032000400020403");
        assertTrue(ClientCertificateRequest.parse(request).accepts(new X509Certificate[] { ecLeaf }));
        assertFalse(accepts(ecLeaf, 0x0503));
        assertTrue(accepts(pssLeaf, 0x0804));
        assertTrue(accepts(pssLeaf, 0x0809));
        assertFalse(accepts(pssLeaf, 0x0805));
        X509Certificate wrongCurve = certificate(ec, ec, "SHA256withECDSA", "ca");
        KeyPairGenerator otherGenerator = KeyPairGenerator.getInstance("EC");
        otherGenerator.initialize(new ECGenParameterSpec("secp384r1"));
        X509Certificate wrongIssuer = certificate(otherGenerator.generateKeyPair(), otherGenerator.generateKeyPair(), "SHA384withECDSA", "other");
        BitSet offered = new BitSet();
        offered.set(0x0403);
        assertFalse(QuicCertificateSignatures.acceptableForClient(new X509Certificate[] { wrongCurve, wrongIssuer }, offered));
    }

    private static boolean accepts(X509Certificate certificate, int scheme) {
        BitSet offered = new BitSet();
        offered.set(scheme);
        return QuicCertificateSignatures.acceptableForClient(new X509Certificate[] { certificate }, offered);
    }

    private static X509Certificate certificate(KeyPair subject, KeyPair issuer, String signature, String issuerName) throws Exception {
        var builder = new JcaX509v3CertificateBuilder(new X500Principal("CN=" + issuerName), BigInteger.ONE, new Date(0), new Date(2208988800000L), new X500Principal("CN=client"), subject.getPublic());
        var signer = new JcaContentSignerBuilder(signature).setProvider(new BouncyCastleProvider()).build(issuer.getPrivate());
        return new JcaX509CertificateConverter().getCertificate(builder.build(signer));
    }
}
