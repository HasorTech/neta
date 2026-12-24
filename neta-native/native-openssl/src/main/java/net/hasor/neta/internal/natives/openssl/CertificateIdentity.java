/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.openssl;
import java.io.IOException;
import java.net.*;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509CertSelector;
import java.security.cert.X509Certificate;
import java.text.Normalizer;
import java.util.Locale;

/** Matches only DNS and IP subject alternative names. Trust is checked separately by the engine. */
final class CertificateIdentity {
    private final String dns;
    private final byte[] address;

    CertificateIdentity(String host) {
        // Malformed IP literals must never fall back to a DNS identity.
        if (host != null && host.indexOf(':') >= 0) {
            this.address = this.ipv6(host);
            this.dns = null;
        } else if (host != null && host.chars().allMatch(c -> c == '.' || c >= '0' && c <= '9')) {
            this.address = this.ipv4(host);
            this.dns = null;
        } else {
            this.address = null;
            this.dns = this.asciiName(host);
        }
    }

    boolean matchesServerName(String expected) {
        return this.dns != null && this.dns.equalsIgnoreCase(this.asciiName(expected));
    }

    boolean matches(X509Certificate certificate) throws CertificateParsingException, IOException {
        if (this.address != null) {
            // Textual SANs can collapse mapped IPv6 to IPv4. Compare the original DER octets.
            byte[] encoded = new byte[this.address.length + 2];
            encoded[0] = 0x04;
            encoded[1] = (byte) this.address.length;
            System.arraycopy(this.address, 0, encoded, 2, this.address.length);
            var selector = new X509CertSelector();
            selector.addSubjectAlternativeName(7, encoded);
            return selector.match(certificate);
        }
        if (this.dns == null) {
            return false;
        }
        var names = certificate.getSubjectAlternativeNames();
        if (names != null) {
            for (var name : names) {
                if (name.size() >= 2 && Integer.valueOf(2).equals(name.get(0)) && name.get(1) instanceof String value && this.matchesDns(value)) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean matchesDns(String value) {
        if (value.chars().anyMatch(c -> c > 0x7f)) {
            return false;
        }
        String name = value.endsWith(".") ? value.substring(0, value.length() - 1) : value;
        if (name.startsWith("*.")) {
            int dot = this.dns.indexOf('.');
            return dot > 0 && this.dns.substring(dot).equalsIgnoreCase(name.substring(1));
        }
        return this.dns.equalsIgnoreCase(name);
    }

    private String asciiName(String name) {
        if (name == null || name.isEmpty()) {
            return null;
        }
        try {
            String ascii = IDN.toASCII(name, IDN.USE_STD3_ASCII_RULES);
            // Direct callers may supply Unicode. Reject lossy JDK mappings such as ß to ss.
            if (!name.equals(ascii)) {
                String normalized = Normalizer.normalize(name, Normalizer.Form.NFC).toLowerCase(Locale.ROOT);
                if (!normalized.equals(IDN.toUnicode(ascii).toLowerCase(Locale.ROOT))) {
                    return null;
                }
            }
            String host = ascii.endsWith(".") ? ascii.substring(0, ascii.length() - 1) : ascii;
            return host.isEmpty() || host.length() > 253 ? null : host;
        } catch (IllegalArgumentException malformed) {
            return null;
        }
    }

    private byte[] ipv4(String host) {
        if (host.length() < 7 || host.length() > 15) {
            return null;
        }
        String[] parts = host.split("\\.", -1);
        if (parts.length != 4) {
            return null;
        }
        byte[] result = new byte[4];
        for (int i = 0; i < parts.length; i++) {
            String part = parts[i];
            if (part.isEmpty() || part.length() > 3 || (part.length() > 1 && part.startsWith("0"))) {
                return null;
            }
            int value = Integer.parseInt(part);
            if (value > 255) {
                return null;
            }
            result[i] = (byte) value;
        }
        return result;
    }

    private byte[] ipv6(String host) {
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        try {
            // Validate literal syntax before InetAddress to avoid name resolution.
            new URI("https://[" + host + "]/").parseServerAuthority();
            byte[] bytes = InetAddress.getByName(host).getAddress();
            if (bytes.length == 4) {
                byte[] mapped = new byte[16];
                mapped[10] = mapped[11] = (byte) 0xff;
                System.arraycopy(bytes, 0, mapped, 12, 4);
                return mapped;
            }
            return bytes;
        } catch (UnknownHostException | URISyntaxException malformed) {
            return null;
        }
    }
}
