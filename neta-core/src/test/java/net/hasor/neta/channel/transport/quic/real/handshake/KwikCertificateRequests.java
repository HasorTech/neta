/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.cert.X509Certificate;
import java.util.HexFormat;
import javax.security.auth.x500.X500Principal;
import tech.kwik.agent15.TlsConstants.SignatureScheme;
import tech.kwik.agent15.extension.CertificateAuthoritiesExtension;
import tech.kwik.agent15.extension.SignatureAlgorithmsExtension;
import tech.kwik.agent15.handshake.CertificateRequestMessage;

public final class KwikCertificateRequests {
    private KwikCertificateRequests() {
    }

    public static CertificateRequestMessage filtered(X509Certificate candidate, String mode) throws Exception {
        var authority = mode.equals("wrong-ca") ? new X500Principal("CN=Other CA") : candidate.getIssuerX500Principal();
        var bytes = new ByteArrayOutputStream();
        var extensions = new DataOutputStream(bytes);
        extensions.write(new SignatureAlgorithmsExtension(SignatureScheme.rsa_pss_rsae_sha256).getBytes());
        extensions.write(new CertificateAuthoritiesExtension(authority).getBytes());
        var filters = new ByteArrayOutputStream();
        var oids = new DataOutputStream(filters);
        var keyUsage = switch (mode) {
            case "presence" -> "";
            case "wrong-ku" -> "03020204";
            case "noncanonical-ku" -> "03020080";
            default -> "03020780";
        };
        writeOid(oids, "0603551d0f", keyUsage);
        writeOid(oids, "0603551d25", mode.equals("presence") ? "" : mode.equals("wrong-eku") ? "300a06082b06010505070301" : "300a06082b06010505070302");
        if (mode.equals("unknown")) {
            writeOid(oids, "06022a01", "6f7061717565");
        }
        extensions.writeShort(48); // oid_filters
        extensions.writeShort(filters.size() + 2);
        extensions.writeShort(filters.size());
        filters.writeTo(extensions);
        extensions.writeShort(50); // signature_algorithms_cert
        extensions.writeShort(4);
        extensions.writeShort(2);
        extensions.writeShort(mode.equals("wrong-scheme") ? 0x0501 : 0x0401);
        if (mode.equals("ocsp")) {
            extensions.writeShort(5);
            extensions.writeShort(0);
        } else if (mode.equals("ocsp-v2")) {
            extensions.writeShort(17);
            extensions.writeShort(9);
            extensions.write(HexFormat.of().parseHex("000702000400000000"));
        } else if (mode.equals("padding")) {
            extensions.writeShort(21);
            extensions.writeShort(13);
            extensions.write(new byte[13]);
        } else if (mode.equals("unknown-extension")) {
            extensions.writeShort(0xfafa);
            extensions.writeShort(6);
            extensions.writeBytes("opaque");
        }
        var wire = ByteBuffer.allocate(7 + bytes.size());
        wire.putInt(0x0d000000 | (wire.capacity() - 4)).put((byte) 0).putShort((short) bytes.size()).put(bytes.toByteArray()).flip();
        return CertificateRequestMessage.parse(wire);
    }

    public static CertificateRequestMessage invalidContext(boolean truncated) {
        return new CertificateRequestMessage(new SignatureAlgorithmsExtension(SignatureScheme.rsa_pss_rsae_sha256)) {
            @Override
            public byte[] getBytes() {
                if (truncated)
                    return HexFormat.of().parseHex("0d000004ff000000");
                var ordinary = super.getBytes();
                var wire = ByteBuffer.allocate(ordinary.length + 1);
                wire.putInt(0x0d000000 | (wire.capacity() - 4)).put((byte) 1).put((byte) 'x');
                wire.put(ordinary, 5, ordinary.length - 5);
                return wire.array();
            }
        };
    }

    private static void writeOid(DataOutputStream output, String oidHex, String valuesHex) throws IOException {
        var hex = HexFormat.of();
        var oid = hex.parseHex(oidHex);
        var values = hex.parseHex(valuesHex);
        output.writeByte(oid.length);
        output.write(oid);
        output.writeShort(values.length);
        output.write(values);
    }
}
