/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.*;
import javax.security.auth.x500.X500Principal;

/** In-handshake TLS 1.3 CertificateRequest selection criteria. */
final class ClientCertificateRequest {
    static final int CERTIFICATE_AUTHORITIES = 47;
    static final int OID_FILTERS             = 48;

    final         BitSet signatures            = new BitSet();
    private final BitSet certificateSignatures = new BitSet();
    X500Principal[] authorities;
    private BitSet          requiredKeyUsage;
    private Set<ByteBuffer> requiredExtendedUsage;

    static byte[] encode(byte[] signatureExtension, X509Certificate[] acceptedIssuers) {
        ByteArrayOutputStream names = new ByteArrayOutputStream();
        Set<X500Principal> seen = new HashSet<>();
        if (acceptedIssuers != null) {
            for (X509Certificate cert : acceptedIssuers) {
                // A directly trusted leaf does not identify an issuing CA. Omit the optional hint for such stores.
                if (cert.getBasicConstraints() < 0) {
                    names.reset();
                    break;
                }
                X500Principal subject = cert.getSubjectX500Principal();
                if (seen.add(subject)) {
                    byte[] der = subject.getEncoded();
                    if (der.length > 65535 - signatureExtension.length - 8 - names.size()) {
                        names.reset();
                        break;
                    }
                    names.write(der.length >>> 8);
                    names.write(der.length);
                    names.writeBytes(der);
                }
            }
        }
        int length = signatureExtension.length + (names.size() == 0 ? 0 : 6 + names.size());
        ByteBuffer body = ByteBuffer.allocate(3 + length).put((byte) 0).putShort((short) length).put(signatureExtension);
        if (names.size() > 0) {
            body.putShort((short) CERTIFICATE_AUTHORITIES).putShort((short) (names.size() + 2)).putShort((short) names.size()).put(names.toByteArray());
        }
        return body.array();
    }

    static ClientCertificateRequest parse(byte[] message) throws QuicTlsAlertException {
        ByteBuffer fields = ByteBuffer.wrap(message);
        fields.position(4);
        readHandshakeContext(fields, 2);
        if (Short.toUnsignedInt(fields.getShort()) != fields.remaining()) {
            throw malformed();
        }
        ClientCertificateRequest request = new ClientCertificateRequest();
        BitSet seen = new BitSet();
        while (fields.hasRemaining()) {
            if (fields.remaining() < 4) {
                throw malformed();
            }
            int type = Short.toUnsignedInt(fields.getShort());
            ByteBuffer value = vector(fields);
            if (seen.get(type)) {
                throw new QuicTlsAlertException(47, "Duplicate CertificateRequest extension");
            }
            seen.set(type);
            switch (type) {
                case 13, 50 -> {
                    ByteBuffer list = vector(value);
                    if (value.hasRemaining() || list.remaining() < 2 || (list.remaining() & 1) != 0) {
                        throw malformed();
                    }
                    BitSet algorithms = type == 13 ? request.signatures : request.certificateSignatures;
                    while (list.hasRemaining()) {
                        algorithms.set(Short.toUnsignedInt(list.getShort()));
                    }
                }
                case CERTIFICATE_AUTHORITIES -> request.authorities = readAuthorities(value);
                case OID_FILTERS -> request.readOidFilters(value);
                default -> {
                    if (!QuicTlsExtensionContext.CERTIFICATE_REQUEST.permits(type)) {
                        throw new QuicTlsAlertException(47, "TLS extension not permitted in CertificateRequest");
                    }
                }
            }
        }
        if (request.signatures.isEmpty()) {
            throw new QuicTlsAlertException(109, "CertificateRequest is missing signature_algorithms");
        }
        return request;
    }

    static void readHandshakeContext(ByteBuffer fields, int followingLengthBytes) throws QuicTlsAlertException {
        if (!fields.hasRemaining()) {
            throw new QuicTlsAlertException(50, "Missing certificate_request_context");
        }
        int length = Byte.toUnsignedInt(fields.get());
        if (fields.remaining() < length + followingLengthBytes) {
            throw new QuicTlsAlertException(50, "Truncated certificate_request_context or following length");
        }
        if (length != 0) {
            throw new QuicTlsAlertException(47, "Nonempty in-handshake certificate_request_context");
        }
    }

    static X500Principal[] readAuthorities(ByteBuffer value) throws QuicTlsAlertException {
        ByteBuffer names = vector(value);
        if (value.hasRemaining() || !names.hasRemaining()) {
            throw malformed();
        }
        List<X500Principal> issuers = new ArrayList<>();
        while (names.hasRemaining()) {
            ByteBuffer name = vector(names);
            ByteBuffer encoded = name.duplicate();
            derValue(name, 0x30);
            if (name.hasRemaining()) {
                throw malformed();
            }
            byte[] der = new byte[encoded.remaining()];
            encoded.get(der);
            try {
                issuers.add(new X500Principal(der));
            } catch (IllegalArgumentException invalidName) {
                throw malformed();
            }
        }
        return issuers.toArray(new X500Principal[0]);
    }

    boolean accepts(X509Certificate[] chain) throws CertificateParsingException {
        if (!matchesUsageFilters(chain[0])) {
            return false;
        }
        if (!QuicCertificateSignatures.acceptableForClient(chain, certificateSignatures.isEmpty() ? signatures : certificateSignatures)) {
            return false;
        }
        if (authorities == null) {
            return true;
        }
        List<X500Principal> issuers = Arrays.asList(authorities);
        for (X509Certificate cert : chain) {
            if (issuers.contains(cert.getIssuerX500Principal())) {
                return true;
            }
        }
        return false;
    }

    private void readOidFilters(ByteBuffer extension) throws QuicTlsAlertException {
        ByteBuffer filters = vector(extension);
        if (extension.hasRemaining()) {
            throw malformed();
        }
        Set<ByteBuffer> seen = new HashSet<>();
        while (filters.hasRemaining()) {
            int size = Byte.toUnsignedInt(filters.get());
            if (size > filters.remaining()) {
                throw malformed();
            }
            ByteBuffer oid = filters.slice(filters.position(), size);
            filters.position(filters.position() + size);
            ByteBuffer id = derValue(oid, 6);
            validateOid(id);
            if (oid.hasRemaining()) {
                throw malformed();
            }
            if (!seen.add(id)) {
                throw new QuicTlsAlertException(47, "Duplicate CertificateRequest OID filter");
            }
            ByteBuffer values = vector(filters);
            if (id.equals(ByteBuffer.wrap(new byte[] { 0x55, 0x1d, 0x0f }))) {
                requiredKeyUsage = new BitSet();
                if (values.hasRemaining()) {
                    ByteBuffer bits = derValue(values, 3);
                    if (values.hasRemaining() || !bits.hasRemaining()) {
                        throw malformed();
                    }
                    int unused = Byte.toUnsignedInt(bits.get());
                    // DER omits all trailing zero bits for a named bit list (X.690 section 11.2.2).
                    int trailingZeros = bits.hasRemaining() ? Integer.numberOfTrailingZeros(Byte.toUnsignedInt(bits.get(bits.limit() - 1))) : 0;
                    if (unused > 7 || unused != trailingZeros) {
                        throw malformed();
                    }
                    for (int i = 0; bits.hasRemaining(); i += 8) {
                        int octet = Byte.toUnsignedInt(bits.get());
                        for (int bit = 0; bit < 8; bit++) {
                            if ((octet & (0x80 >>> bit)) != 0) {
                                requiredKeyUsage.set(i + bit);
                            }
                        }
                    }
                }
            } else if (id.equals(ByteBuffer.wrap(new byte[] { 0x55, 0x1d, 0x25 }))) {
                requiredExtendedUsage = values.hasRemaining() ? extendedUsages(values) : Set.of();
                if (requiredExtendedUsage.contains(ByteBuffer.wrap(new byte[] { 0x55, 0x1d, 0x25, 0 }))) {
                    throw new QuicTlsAlertException(47, "anyExtendedKeyUsage in CertificateRequest");
                }
            }
        }
    }

    private boolean matchesUsageFilters(X509Certificate leaf) {
        if (requiredKeyUsage != null) {
            boolean[] actual = leaf.getKeyUsage();
            if (actual == null || requiredKeyUsage.length() > actual.length) {
                return false;
            }
            for (int i = requiredKeyUsage.nextSetBit(0); i >= 0; i = requiredKeyUsage.nextSetBit(i + 1)) {
                if (!actual[i]) {
                    return false;
                }
            }
        }
        if (requiredExtendedUsage != null) {
            byte[] actual = leaf.getExtensionValue("2.5.29.37");
            if (actual == null) {
                return false;
            }
            try {
                return extendedUsages(derValue(ByteBuffer.wrap(actual), 4)).containsAll(requiredExtendedUsage);
            } catch (QuicTlsAlertException invalidCertificate) {
                return false;
            }
        }
        return true;
    }

    private static Set<ByteBuffer> extendedUsages(ByteBuffer value) throws QuicTlsAlertException {
        ByteBuffer sequence = derValue(value, 0x30);
        if (value.hasRemaining() || !sequence.hasRemaining()) {
            throw malformed();
        }
        Set<ByteBuffer> result = new HashSet<>();
        while (sequence.hasRemaining()) {
            ByteBuffer oid = derValue(sequence, 6);
            validateOid(oid);
            result.add(oid);
        }
        return result;
    }

    private static void validateOid(ByteBuffer oid) throws QuicTlsAlertException {
        if (!oid.hasRemaining() || oid.get(oid.limit() - 1) < 0) {
            throw malformed();
        }
        boolean start = true;
        for (int i = oid.position(); i < oid.limit(); i++) {
            byte octet = oid.get(i);
            if (start && octet == (byte) 0x80) {
                throw malformed();
            }
            start = octet >= 0;
        }
    }

    private static ByteBuffer derValue(ByteBuffer fields, int tag) throws QuicTlsAlertException {
        if (fields.remaining() < 2 || Byte.toUnsignedInt(fields.get()) != tag) {
            throw malformed();
        }
        int length = Byte.toUnsignedInt(fields.get());
        if (length >= 128) {
            int count = length & 127;
            // Each extension fits in a TLS uint16 vector.
            if (count < 1 || count > 2 || count > fields.remaining() || fields.get(fields.position()) == 0) {
                throw malformed();
            }
            length = Byte.toUnsignedInt(fields.get());
            if (count == 2) {
                length = (length << 8) | Byte.toUnsignedInt(fields.get());
            }
            if (length < 128) {
                throw malformed();
            }
        }
        return take(fields, length);
    }

    private static ByteBuffer vector(ByteBuffer fields) throws QuicTlsAlertException {
        if (fields.remaining() < 2) {
            throw malformed();
        }
        return take(fields, Short.toUnsignedInt(fields.getShort()));
    }

    private static ByteBuffer take(ByteBuffer fields, int length) throws QuicTlsAlertException {
        if (length > fields.remaining()) {
            throw malformed();
        }
        ByteBuffer value = fields.slice(fields.position(), length);
        fields.position(fields.position() + length);
        return value;
    }

    private static QuicTlsAlertException malformed() {
        return new QuicTlsAlertException(50, "Malformed TLS certificate request or selection criteria");
    }
}
