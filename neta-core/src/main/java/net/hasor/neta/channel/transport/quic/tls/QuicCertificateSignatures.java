/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.security.AlgorithmParameters;
import java.security.GeneralSecurityException;
import java.security.PublicKey;
import java.security.cert.X509Certificate;
import java.security.interfaces.ECPublicKey;
import java.security.interfaces.RSAKey;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.ECParameterSpec;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PSSParameterSpec;
import java.util.BitSet;

/** Server chain preference under RFC 8446 sections 4.2.3 and 4.4.2.2. */
final class QuicCertificateSignatures {
    static final         int PREFERRED    = 4;
    static final         int LEGACY_MATCH = 2;
    private static final int PROHIBITED   = -2;

    private QuicCertificateSignatures() {
    }

    static int rank(X509Certificate[] chain, BitSet offered) {
        boolean legacy = false;
        boolean matched = true;
        for (int i = 0; i < chain.length; i++) {
            X509Certificate cert = chain[i];
            if (cert == null) {
                return 0;
            }
            if (i == chain.length - 1 && selfSigned(cert)) {
                continue;
            }
            PublicKey issuer = i + 1 < chain.length && chain[i + 1] != null ? chain[i + 1].getPublicKey() : null;
            int scheme = scheme(cert, issuer);
            if (scheme == PROHIBITED) {
                return 0;
            }
            boolean advertised = scheme >= 0 && offered.get(scheme);
            if (scheme == 0x0201 || scheme == 0x0203) {
                if (!advertised) {
                    return 0;
                }
                legacy = true;
            }
            matched &= advertised;
        }
        if (legacy) {
            return matched ? LEGACY_MATCH : 1;
        }
        return matched ? PREFERRED : 3;
    }

    /**
     * A client commonly omits a trust anchor from its certificate chain.
     * Its issuer's key type or curve is then unavailable to the sender.
     */
    static boolean acceptableForClient(X509Certificate[] chain, BitSet offered) {
        for (int i = 0; i < chain.length; i++) {
            X509Certificate cert = chain[i];
            if (cert == null) {
                return false;
            }
            if (i == chain.length - 1 && selfSigned(cert)) {
                continue;
            }
            PublicKey issuer = i + 1 < chain.length && chain[i + 1] != null ? chain[i + 1].getPublicKey() : null;
            int candidate = scheme(cert, issuer);
            if (candidate >= 0 && offered.get(candidate)) {
                continue;
            }
            if (issuer == null) {
                candidate = switch (cert.getSigAlgOID()) {
                    case "1.2.840.10045.4.3.2" -> 0x0403;
                    case "1.2.840.10045.4.3.3" -> 0x0503;
                    case "1.2.840.10045.4.3.4" -> 0x0603;
                    case "1.2.840.113549.1.1.10" -> pssScheme(cert, null);
                    default -> -1;
                };
                if (candidate >= 0 && (offered.get(candidate) || "1.2.840.113549.1.1.10".equals(cert.getSigAlgOID()) && offered.get(candidate + 5))) {
                    continue;
                }
            }
            return false;
        }
        return true;
    }

    private static boolean selfSigned(X509Certificate cert) {
        if (!cert.getIssuerX500Principal().equals(cert.getSubjectX500Principal())) {
            return false;
        }
        try {
            cert.verify(cert.getPublicKey());
            return true;
        } catch (GeneralSecurityException e) {
            return false;
        }
    }

    private static int scheme(X509Certificate cert, PublicKey issuer) {
        return switch (cert.getSigAlgOID()) {
            case "1.2.840.113549.1.1.4", "1.3.14.3.2.3", "1.2.840.113549.1.1.14", "1.2.840.10045.4.3.1", "1.2.840.10040.4.3", "1.3.14.3.2.27", "2.16.840.1.101.3.4.3.1", "2.16.840.1.101.3.4.3.2", "2.16.840.1.101.3.4.3.3", "2.16.840.1.101.3.4.3.4" -> PROHIBITED;
            case "1.2.840.113549.1.1.5", "1.3.14.3.2.29" -> 0x0201;
            case "1.2.840.10045.4.1" -> 0x0203;
            case "1.2.840.113549.1.1.11" -> 0x0401;
            case "1.2.840.113549.1.1.12" -> 0x0501;
            case "1.2.840.113549.1.1.13" -> 0x0601;
            case "1.2.840.10045.4.3.2" -> ecScheme(issuer, "secp256r1", 0x0403);
            case "1.2.840.10045.4.3.3" -> ecScheme(issuer, "secp384r1", 0x0503);
            case "1.2.840.10045.4.3.4" -> ecScheme(issuer, "secp521r1", 0x0603);
            case "1.2.840.113549.1.1.10" -> issuer == null ? -1 : pssScheme(cert, issuer);
            case "1.3.101.112" -> 0x0807;
            case "1.3.101.113" -> 0x0808;
            default -> -1;
        };
    }

    private static int ecScheme(PublicKey issuer, String curve, int scheme) {
        if (!(issuer instanceof ECPublicKey ecKey)) {
            return -1;
        }
        try {
            AlgorithmParameters parameters = AlgorithmParameters.getInstance("EC");
            parameters.init(new ECGenParameterSpec(curve));
            ECParameterSpec expected = parameters.getParameterSpec(ECParameterSpec.class);
            ECParameterSpec actual = ecKey.getParams();
            return expected.getCurve().equals(actual.getCurve()) && expected.getGenerator().equals(actual.getGenerator()) && expected.getOrder().equals(actual.getOrder()) && expected.getCofactor() == actual.getCofactor() ? scheme : -1;
        } catch (GeneralSecurityException e) {
            return -1;
        }
    }

    private static boolean weakDigest(String algorithm) {
        return "SHA-1".equalsIgnoreCase(algorithm) || "MD5".equalsIgnoreCase(algorithm) || "SHA-224".equalsIgnoreCase(algorithm);
    }

    private static boolean samePssParameters(PSSParameterSpec signature, PSSParameterSpec key) {
        return signature.getDigestAlgorithm().equalsIgnoreCase(key.getDigestAlgorithm()) && signature.getMGFAlgorithm().equalsIgnoreCase(key.getMGFAlgorithm()) && key.getMGFParameters() instanceof MGF1ParameterSpec mask && signature.getDigestAlgorithm().equalsIgnoreCase(mask.getDigestAlgorithm()) && signature.getSaltLength() == key.getSaltLength() && signature.getTrailerField() == key.getTrailerField();
    }

    private static int pssScheme(X509Certificate cert, PublicKey issuer) {
        byte[] encoded = cert.getSigAlgParams();
        if (encoded == null) {
            return -1;
        }
        try {
            AlgorithmParameters params = AlgorithmParameters.getInstance("RSASSA-PSS");
            params.init(encoded);
            PSSParameterSpec pss = params.getParameterSpec(PSSParameterSpec.class);
            if (weakDigest(pss.getDigestAlgorithm()) || pss.getMGFParameters() instanceof MGF1ParameterSpec mask && weakDigest(mask.getDigestAlgorithm())) {
                return PROHIBITED;
            }
            if (!"MGF1".equalsIgnoreCase(pss.getMGFAlgorithm()) || !(pss.getMGFParameters() instanceof MGF1ParameterSpec mgf) || !pss.getDigestAlgorithm().equalsIgnoreCase(mgf.getDigestAlgorithm()) || pss.getTrailerField() != 1) {
                return -1;
            }
            if (issuer != null) {
                if (!(issuer instanceof RSAKey rsa)) {
                    return -1;
                }
                if (rsa.getParams() instanceof PSSParameterSpec keyParams && !samePssParameters(pss, keyParams)) {
                    return -1;
                }
            }
            int scheme = switch (pss.getDigestAlgorithm()) {
                case "SHA-256" -> pss.getSaltLength() == 32 ? 0x0804 : -1;
                case "SHA-384" -> pss.getSaltLength() == 48 ? 0x0805 : -1;
                case "SHA-512" -> pss.getSaltLength() == 64 ? 0x0806 : -1;
                default -> -1;
            };
            if (issuer == null) {
                return scheme;
            }
            if (scheme >= 0 && "RSASSA-PSS".equalsIgnoreCase(issuer.getAlgorithm())) {
                return scheme + 5;
            }
            return "RSA".equalsIgnoreCase(issuer.getAlgorithm()) ? scheme : -1;
        } catch (GeneralSecurityException | java.io.IOException e) {
            return -1;
        }
    }
}
