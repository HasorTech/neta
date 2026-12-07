/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.security.cert.*;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsHandshakeEncoding.*;

/** TLS Certificate and CertificateVerify encoding, validation and signatures. */
final class QuicTlsCertificate {
    static final         int    HT_CERTIFICATE             = 0x0B;
    static final         int    HT_CERTIFICATE_VERIFY      = 0x0F;
    static final         int    SIG_RSA_PSS_RSAE_SHA256    = 0x0804;
    static final         int    SIG_ECDSA_SECP256R1_SHA256 = 0x0403;
    private static final String ANY_EXTENDED_KEY_USAGE     = "2.5.29.37.0";

    static byte[] encodeChain(X509Certificate[] sentChain) throws Exception {
        ByteArrayOutputStream body = new ByteArrayOutputStream(4096);

        // certificate_request_context, fixed to empty on the server side.
        body.write(0x00);

        // certificate_list
        ByteArrayOutputStream certList = new ByteArrayOutputStream(4096);

        for (X509Certificate cert : sentChain) {
            byte[] certDer = cert.getEncoded();
            certList.write((certDer.length >> 16) & 0xFF);
            certList.write((certDer.length >> 8) & 0xFF);
            certList.write(certDer.length & 0xFF);
            certList.write(certDer);
            // Extensions attached to each certificate entry; left empty here.
            certList.write(0x00);
            certList.write(0x00);
        }

        byte[] certListBytes = certList.toByteArray();
        body.write((certListBytes.length >> 16) & 0xFF);
        body.write((certListBytes.length >> 8) & 0xFF);
        body.write(certListBytes.length & 0xFF);
        body.write(certListBytes);

        return wrapHandshakeMessage(HT_CERTIFICATE, body.toByteArray());
    }

    static int credentialSignatureScheme(X509Certificate[] chain, String purpose) throws GeneralSecurityException {
        if (chain == null || chain.length == 0) {
            return -1;
        }
        for (X509Certificate certificate : chain) {
            if (certificate == null || certificate.getVersion() != 3) {
                return -1;
            }
        }
        X509Certificate leaf = chain[0];
        try {
            leaf.checkValidity();
        } catch (CertificateExpiredException | CertificateNotYetValidException outsideValidity) {
            return -1;
        }
        boolean[] usage = leaf.getKeyUsage();
        if (usage != null && (usage.length == 0 || !usage[0])) {
            return -1;
        }
        List<String> purposes = leaf.getExtendedKeyUsage();
        if (purposes != null && !purposes.contains(purpose) && !purposes.contains(ANY_EXTENDED_KEY_USAGE)) {
            return -1;
        }
        return certificateVerifyScheme(leaf.getPublicKey());
    }

    private static int certificateVerifyScheme(PublicKey key) throws GeneralSecurityException {
        if ("RSA".equalsIgnoreCase(key.getAlgorithm())) {
            return SIG_RSA_PSS_RSAE_SHA256;
        }
        if (key instanceof ECPublicKey ecKey) {
            AlgorithmParameters parameters = AlgorithmParameters.getInstance("EC");
            parameters.init(new ECGenParameterSpec("secp256r1"));
            ECParameterSpec required = parameters.getParameterSpec(ECParameterSpec.class);
            ECParameterSpec actual = ecKey.getParams();
            if (required.getCurve().equals(actual.getCurve()) && required.getGenerator().equals(actual.getGenerator()) && required.getOrder().equals(actual.getOrder()) && required.getCofactor() == actual.getCofactor()) {
                return SIG_ECDSA_SECP256R1_SHA256;
            }
        }
        return -1;
    }

    private static byte[] certificateVerifyInput(byte[] transcriptHash, boolean server) {
        ByteArrayOutputStream input = new ByteArrayOutputStream(130);
        byte[] padding = new byte[64];
        Arrays.fill(padding, (byte) 0x20);
        input.writeBytes(padding);
        input.writeBytes((server ? "TLS 1.3, server CertificateVerify" : "TLS 1.3, client CertificateVerify").getBytes(StandardCharsets.US_ASCII));
        input.write(0);
        input.writeBytes(transcriptHash);
        return input.toByteArray();
    }

    static byte[] buildCertificateVerify(byte[] transcriptHash, int sigAlgorithm, PrivateKey privateKey, boolean server) throws Exception {
        byte[] contentToSign = certificateVerifyInput(transcriptHash, server);
        byte[] signature;

        if (sigAlgorithm == SIG_RSA_PSS_RSAE_SHA256) {
            signature = signRsaPss(contentToSign, privateKey);
        } else {
            Signature sig = Signature.getInstance("SHA256withECDSA");
            try {
                sig.initSign(privateKey);
            } catch (InvalidKeyException incompatibleKey) {
                // Some PEM providers name a software EC key "ECDSA", which SunEC rejects at initSign.
                if (!(privateKey instanceof ECPrivateKey ecKey) || !"ECDSA".equalsIgnoreCase(privateKey.getAlgorithm())) {
                    throw incompatibleKey;
                }
                ECPrivateKeySpec keySpec = new ECPrivateKeySpec(ecKey.getS(), ecKey.getParams());
                sig = Signature.getInstance("SHA256withECDSA");
                sig.initSign(KeyFactory.getInstance("EC").generatePrivate(keySpec));
            }
            sig.update(contentToSign);
            signature = sig.sign();
        }

        // Assemble the CertificateVerify message.
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeUint16(body, sigAlgorithm);
        writeUint16(body, signature.length);
        body.write(signature);

        return wrapHandshakeMessage(HT_CERTIFICATE_VERIFY, body.toByteArray());
    }

    private static byte[] signRsaPss(byte[] data, PrivateKey privateKey) throws Exception {
        // Prefer RSASSA-PSS first (Java 11+).
        try {
            Signature sig = Signature.getInstance("RSASSA-PSS");
            AlgorithmParameterSpec pssParams = new java.security.spec.PSSParameterSpec("SHA-256", "MGF1", new java.security.spec.MGF1ParameterSpec("SHA-256"), 32, 1);
            sig.setParameter(pssParams);
            sig.initSign(privateKey);
            sig.update(data);
            return sig.sign();
        } catch (NoSuchAlgorithmException e) {
            // Fall back to the BouncyCastle provider if present.
            Provider bcProvider = Security.getProvider("BC");
            if (bcProvider != null) {
                try {
                    Signature sig = Signature.getInstance("SHA256withRSAandMGF1", bcProvider);
                    sig.initSign(privateKey);
                    sig.update(data);
                    return sig.sign();
                } catch (Exception ignored) {
                }
            }
            // TLS 1.3 requires RSA-PSS; SHA256withRSA using PKCS#1 v1.5 is not allowed, see RFC 8446 §4.2.3.
            throw new NoSuchAlgorithmException("RSA-PSS signature not available. TLS 1.3 requires RSASSA-PSS; " + "please use Java 11+ or add BouncyCastle provider.");
        }
    }

    static X509Certificate[] parseCertificateMessage(byte[] message, boolean allowEmpty) throws CertificateException, QuicTlsAlertException {
        ByteBuffer fields = ByteBuffer.wrap(message);
        fields.position(4);
        ClientCertificateRequest.readHandshakeContext(fields, 3);
        int listLength = readUint24(fields);
        if (listLength == 0 && !allowEmpty || listLength != fields.remaining()) {
            throw new QuicTlsAlertException(50, "Invalid certificate_list length");
        }

        CertificateFactory factory = CertificateFactory.getInstance("X.509");
        List<X509Certificate> chain = new ArrayList<>();
        while (fields.hasRemaining()) {
            if (fields.remaining() < 3) {
                throw new QuicTlsAlertException(50, "Truncated CertificateEntry");
            }
            int length = readUint24(fields);
            if (length == 0 || length > fields.remaining() - 2) {
                throw new QuicTlsAlertException(50, "Invalid CertificateEntry length");
            }
            int start = fields.position();
            fields.position(start + length);
            int extensions = Short.toUnsignedInt(fields.getShort());
            if (extensions > fields.remaining()) {
                throw new QuicTlsAlertException(50, "Truncated CertificateEntry extensions");
            }
            if (extensions != 0) {
                rejectCertificateExtension(fields, extensions);
            }

            // The TLS vector carries exactly one DER certificate; CertificateFactory also accepts PEM.
            ByteArrayInputStream input = new ByteArrayInputStream(message, start, length);
            if (message[start] != 0x30) {
                throw new CertificateException("TLS CertificateEntry requires a DER certificate");
            }
            X509Certificate certificate = (X509Certificate) factory.generateCertificate(input);
            if (input.available() != 0) {
                throw new CertificateException("Trailing bytes in TLS CertificateEntry");
            }
            if (certificate.getVersion() != 3) {
                throw new QuicTlsAlertException(43, "TLS 1.3 requires an X.509v3 certificate");
            }
            chain.add(certificate);
        }
        return chain.toArray(new X509Certificate[0]);
    }

    private static void rejectCertificateExtension(ByteBuffer fields, int length) throws QuicTlsAlertException {
        // Neither ClientHello nor CertificateRequest asks the peer for CertificateEntry extensions.
        if (length < 4) {
            throw new QuicTlsAlertException(50, "Truncated CertificateEntry extension header");
        }
        int type = Short.toUnsignedInt(fields.getShort());
        if (Short.toUnsignedInt(fields.getShort()) > length - 4) {
            throw new QuicTlsAlertException(50, "Truncated CertificateEntry extension value");
        }
        if (!QuicTlsExtensionContext.CERTIFICATE.permits(type)) {
            throw new QuicTlsAlertException(47, "Unexpected CertificateEntry extension");
        }
        throw new QuicTlsAlertException(110, "Unsolicited CertificateEntry extension");
    }

    static boolean verifyCertificateVerify(byte[] cvMsg, byte[] transcriptHash, X509Certificate peerCertificate, boolean server) throws Exception {
        // cvMsg structure: type(1) + length(3) + sigAlg(2) + sigLen(2) + signature.
        int pos = 4;
        if (pos + 4 > cvMsg.length) {
            throw new QuicTlsAlertException(50, "Truncated CertificateVerify");
        }

        int sigAlgorithm = ((cvMsg[pos] & 0xFF) << 8) | (cvMsg[pos + 1] & 0xFF);
        pos += 2;
        int sigLen = ((cvMsg[pos] & 0xFF) << 8) | (cvMsg[pos + 1] & 0xFF);
        pos += 2;
        if (sigLen != cvMsg.length - pos) {
            throw new QuicTlsAlertException(50, "Invalid CertificateVerify signature length");
        }

        byte[] signature = new byte[sigLen];
        System.arraycopy(cvMsg, pos, signature, 0, sigLen);

        byte[] contentToVerify = certificateVerifyInput(transcriptHash, server);

        PublicKey publicKey = peerCertificate.getPublicKey();
        if (sigAlgorithm != certificateVerifyScheme(publicKey)) {
            throw new QuicTlsAlertException(47, "CertificateVerify scheme does not match an offered scheme for this key");
        }
        if (sigAlgorithm == SIG_RSA_PSS_RSAE_SHA256) {
            return verifyRsaPss(contentToVerify, signature, publicKey);
        } else if (sigAlgorithm == SIG_ECDSA_SECP256R1_SHA256) {
            Signature sig = Signature.getInstance("SHA256withECDSA");
            sig.initVerify(publicKey);
            sig.update(contentToVerify);
            return sig.verify(signature);
        } else {
            return false; // Unsupported signature algorithm for now.
        }
    }

    private static boolean verifyRsaPss(byte[] data, byte[] signature, PublicKey publicKey) throws Exception {
        // Prefer RSASSA-PSS first (Java 11+).
        try {
            Signature sig = Signature.getInstance("RSASSA-PSS");
            AlgorithmParameterSpec pssParams = new java.security.spec.PSSParameterSpec("SHA-256", "MGF1", new java.security.spec.MGF1ParameterSpec("SHA-256"), 32, 1);
            sig.setParameter(pssParams);
            sig.initVerify(publicKey);
            sig.update(data);
            return sig.verify(signature);
        } catch (NoSuchAlgorithmException e) {
            // Fall back to BouncyCastle.
            Provider bcProvider = Security.getProvider("BC");
            if (bcProvider != null) {
                try {
                    Signature sig = Signature.getInstance("SHA256withRSAandMGF1", bcProvider);
                    sig.initVerify(publicKey);
                    sig.update(data);
                    return sig.verify(signature);
                } catch (Exception ignored) {
                }
            }
            throw new NoSuchAlgorithmException("RSA-PSS verification not available. " + "Please use Java 11+ or add BouncyCastle provider.");
        }
    }

    static boolean matchesPrivateKey(PrivateKey key, PublicKey publicKey) {
        if (key == null) {
            return false;
        }
        String algorithm = switch (publicKey.getAlgorithm().toUpperCase(Locale.ROOT)) {
            case "RSA" -> "RSASSA-PSS";
            case "EC", "ECDSA" -> "SHA256withECDSA";
            default -> null;
        };
        if (algorithm == null) {
            return false;
        }
        try {
            byte[] challenge = new byte[32];
            new SecureRandom().nextBytes(challenge);
            Signature signature = Signature.getInstance(algorithm);
            if ("RSASSA-PSS".equals(algorithm)) {
                signature.setParameter(new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1));
            }
            signature.initSign(key);
            signature.update(challenge);
            byte[] signed = signature.sign();
            signature.initVerify(publicKey);
            signature.update(challenge);
            return signature.verify(signed);
        } catch (GeneralSecurityException invalid) {
            return false;
        }
    }

}
