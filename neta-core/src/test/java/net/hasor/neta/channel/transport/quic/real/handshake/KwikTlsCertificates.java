/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.math.BigInteger;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.List;
import javax.security.auth.x500.X500Principal;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikPeer;
import org.bouncycastle.asn1.x509.*;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509CertificateHolder;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;

final class KwikTlsCertificates {
    private KwikTlsCertificates() {
    }

    static final X509Certificate                        idnCertificate;
    static final X509Certificate                        ecCertificate;
    static final PrivateKey                             ecKey;
    static final X509Certificate                        ecClientLeaf;
    static final X509Certificate                        selectionCa;
    static final X509Certificate                        weakSignatureLeaf;
    static final java.util.Map<String, X509Certificate> selectionCertificates = new java.util.HashMap<>();

    static {
        try {
            var base = QuicTlsTestSupport.serverConfig();
            var cert = KwikPeer.selfSignedServerTemplate(base.getCertChainDirect()[0]);
            cert.replaceExtension(Extension.subjectAlternativeName, false, new GeneralNames(new GeneralName(GeneralName.dNSName, "xn--bcher-kva.example")));
            var signer = new JcaContentSignerBuilder("SHA256withRSA").build(base.getPrivateKeyDirect());
            idnCertificate = new JcaX509CertificateConverter().getCertificate(cert.build(signer));
            var keys = KeyPairGenerator.getInstance("EC");
            keys.initialize(new ECGenParameterSpec("secp256r1"));
            var keyPair = keys.generateKeyPair();
            var localhost = base.getCertChainDirect()[0];
            var subject = localhost.getSubjectX500Principal();
            var ec = new JcaX509v3CertificateBuilder(subject, BigInteger.TWO, localhost.getNotBefore(), localhost.getNotAfter(), subject, keyPair.getPublic());
            var extensions = new JcaX509CertificateHolder(localhost).getExtensions();
            for (var type : List.of(Extension.subjectAlternativeName, Extension.keyUsage, Extension.extendedKeyUsage)) {
                ec.addExtension(extensions.getExtension(type));
            }
            ecKey = keyPair.getPrivate();
            var ecSigner = new JcaContentSignerBuilder("SHA256withECDSA").build(ecKey);
            ecCertificate = new JcaX509CertificateConverter().getCertificate(ec.build(ecSigner));
            var clientIssuer = keys.generateKeyPair();
            var ecClient = new JcaX509v3CertificateBuilder(new X500Principal("CN=Client Test CA"), BigInteger.ONE, localhost.getNotBefore(), localhost.getNotAfter(), new X500Principal("CN=client"), keyPair.getPublic());
            ecClientLeaf = new JcaX509CertificateConverter().getCertificate(ecClient.build(new JcaContentSignerBuilder("SHA256withECDSA").build(clientIssuer.getPrivate())));
            ecClientLeaf.verify(clientIssuer.getPublic());
            // The TLS certificate signature and the handshake signature exercise separate selectors.
            var issuer = new X500Principal("CN=QUIC selection issuer");
            var now = Instant.now();
            var caKeys = KeyPairGenerator.getInstance("RSA");
            caKeys.initialize(2048);
            var caPair = caKeys.generateKeyPair();
            var ca = new JcaX509v3CertificateBuilder(issuer, BigInteger.ONE, localhost.getNotBefore(), localhost.getNotAfter(), issuer, caPair.getPublic());
            ca.addExtension(Extension.basicConstraints, true, new BasicConstraints(0));
            ca.addExtension(Extension.keyUsage, true, new KeyUsage(KeyUsage.keyCertSign));
            selectionCa = new JcaX509CertificateConverter().getCertificate(ca.build(new JcaContentSignerBuilder("SHA256withRSA").build(caPair.getPrivate())));
            var weak = new JcaX509v3CertificateBuilder(issuer, BigInteger.valueOf(100), localhost.getNotBefore(), localhost.getNotAfter(), subject, localhost.getPublicKey());
            for (var type : List.of(Extension.subjectAlternativeName, Extension.keyUsage, Extension.extendedKeyUsage)) {
                weak.addExtension(extensions.getExtension(type));
            }
            weakSignatureLeaf = new JcaX509CertificateConverter().getCertificate(weak.build(new JcaContentSignerBuilder("MD5withRSA").build(caPair.getPrivate())));
            for (String name : List.of("rsa256", "rsa384", "ec384", "clientOnly", "expired", "future", "noSignature", "expiredClient", "futureClient", "client", "otherClient")) {
                Date before = Date.from(now.plus(name.startsWith("future") ? 1 : -2, ChronoUnit.DAYS));
                Date after = Date.from(now.plus(name.startsWith("expired") ? -1 : 2, ChronoUnit.DAYS));
                var key = name.equals("ec384") || name.equals("otherClient") ? keyPair.getPublic() : localhost.getPublicKey();
                var builder = new JcaX509v3CertificateBuilder(issuer, BigInteger.valueOf(selectionCertificates.size() + 1L), before, after, name.equals("otherClient") ? new X500Principal("CN=second QUIC client") : subject, key);
                builder.addExtension(extensions.getExtension(Extension.subjectAlternativeName));
                builder.addExtension(Extension.keyUsage, true, new KeyUsage(name.equals("noSignature") ? KeyUsage.keyEncipherment : KeyUsage.digitalSignature | KeyUsage.keyEncipherment));
                builder.addExtension(Extension.extendedKeyUsage, false, new ExtendedKeyUsage((name.equals("clientOnly") || name.endsWith("Client") || name.equals("client")) ? KeyPurposeId.id_kp_clientAuth : KeyPurposeId.id_kp_serverAuth));
                var signing = new JcaContentSignerBuilder(name.endsWith("384") ? "SHA384withRSA" : "SHA256withRSA");
                selectionCertificates.put(name, new JcaX509CertificateConverter().getCertificate(builder.build(signing.build(caPair.getPrivate()))));
            }
        } catch (Exception failure) {
            throw new ExceptionInInitializerError(failure);
        }
    }
}
