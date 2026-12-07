/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.NetworkUtils;
import net.hasor.cobble.StringUtils;

/** Wire encoding and validation of Hello extensions shared by both TLS endpoint roles. */
final class QuicTlsHelloExtensions {
    // Extension types
    static final int EXT_SERVER_NAME               = 0x0000;
    static final int EXT_SUPPORTED_GROUPS          = 0x000A;
    static final int EXT_SIGNATURE_ALGORITHMS      = 0x000D;
    static final int EXT_ALPN                      = 0x0010;
    static final int EXT_PADDING                   = 0x0015;
    static final int EXT_PRE_SHARED_KEY            = 0x0029;
    static final int EXT_EARLY_DATA                = 0x002A;
    static final int EXT_COOKIE                    = 0x002C;
    static final int EXT_PSK_MODES                 = 0x002D;
    static final int EXT_SIGNATURE_ALGORITHMS_CERT = 0x0032;
    static final int EXT_KEY_SHARE                 = 0x0033;
    static final int EXT_QUIC_TRANSPORT_PARAMS     = 0x0039;
    static final int TLS_VERSION_13                = 0x0304;
    static final int EXT_SUPPORTED_VERSIONS        = 0x002B;

    private QuicTlsHelloExtensions() {
    }

    static void validateSupportedGroups(byte[] message, int pos, int length) throws QuicTlsAlertException {
        if (length < 4 || (length & 1) != 0 || (((message[pos] & 255) << 8) | (message[pos + 1] & 255)) != length - 2) {
            throw new QuicTlsAlertException(50, "Invalid supported_groups vector");
        }
    }

    static void validateOfferedPsks(ByteBuffer fields) throws QuicTlsAlertException {
        if (fields.remaining() < 2) {
            throw new QuicTlsAlertException(50, "Missing PSK identities vector");
        }
        int length = Short.toUnsignedInt(fields.getShort());
        if (length < 7 || length > fields.remaining() - 2) {
            throw new QuicTlsAlertException(50, "Invalid PSK identities vector length");
        }
        int end = fields.position() + length;
        int identities = 0;
        while (fields.position() < end) {
            if (end - fields.position() < 7) {
                throw new QuicTlsAlertException(50, "Truncated PSK identity");
            }
            int size = Short.toUnsignedInt(fields.getShort());
            if (size == 0 || size > end - fields.position() - 4) {
                throw new QuicTlsAlertException(50, "Invalid PSK identity length");
            }
            fields.position(fields.position() + size + 4); // Identity and obfuscated_ticket_age.
            identities++;
        }
        int binderLength = Short.toUnsignedInt(fields.getShort());
        if (binderLength < 33 || binderLength != fields.remaining()) {
            throw new QuicTlsAlertException(50, "Invalid PSK binders vector length");
        }
        int binders = 0;
        while (fields.hasRemaining()) {
            int size = Byte.toUnsignedInt(fields.get());
            if (size < 32 || size > fields.remaining()) {
                throw new QuicTlsAlertException(50, "Invalid PSK binder length");
            }
            fields.position(fields.position() + size);
            binders++;
        }
        if (binders != identities) {
            throw new QuicTlsAlertException(47, "PSK identity and binder counts differ");
        }
    }

    static String dnsName(String name) {
        return StringUtils.removeEnd(NetworkUtils.toDNSAscii(name), ".");
    }

    static String readClientServerName(byte[] message, int start, int end) throws QuicTlsAlertException {
        ByteBuffer names = ByteBuffer.wrap(message, start, end - start);
        if (names.remaining() < 2 || Short.toUnsignedInt(names.getShort()) != names.remaining() || !names.hasRemaining()) {
            throw new QuicTlsAlertException(50, "Invalid ServerNameList length");
        }
        String host = null;
        BitSet types = new BitSet();
        while (names.hasRemaining()) {
            if (names.remaining() < 3) {
                throw new QuicTlsAlertException(50, "Truncated server name");
            }
            int type = Byte.toUnsignedInt(names.get());
            int length = Short.toUnsignedInt(names.getShort());
            if (length > names.remaining() || type == 0 && length == 0) {
                throw new QuicTlsAlertException(50, "Invalid server name length");
            }
            if (types.get(type)) {
                throw new QuicTlsAlertException(47, "Duplicate server name type");
            }
            types.set(type);
            if (type == 0) {
                String value = new String(message, names.position(), length, StandardCharsets.US_ASCII);
                try {
                    host = dnsName(value);
                    if (!value.equalsIgnoreCase(host) || JsseUtils.isIpHost(host)) {
                        throw new IllegalArgumentException();
                    }
                } catch (IllegalArgumentException invalid) {
                    throw new QuicTlsAlertException(47, "Invalid DNS name in ClientHello");
                }
            }
            names.position(names.position() + length);
        }
        return host;
    }

    static int checkHelloLegacyVersion(byte[] hello, int pos) throws QuicTlsAlertException {
        int version = (hello[pos] & 255) << 8 | (hello[pos + 1] & 255);
        if (version == 0x0300) {
            throw new QuicTlsAlertException(70, "SSL 3.0 legacy Hello version is forbidden");
        }
        return version;
    }

    // RFC 8446 §4.2.1 requires resolving supported_versions before interpreting TLS 1.3 fields.
    static int checkHelloVersion(byte[] hello, int pos, int end, boolean clientHello) throws QuicTlsAlertException {
        if (end == pos) {
            throw new QuicTlsAlertException(70, "QUIC requires TLS 1.3");
        }
        if (end - pos < 2 || ((hello[pos] & 255) << 8 | (hello[pos + 1] & 255)) != end - pos - 2) {
            throw new QuicTlsAlertException(50, "Invalid Hello extensions length");
        }
        pos += 2;
        int extensions = pos;
        int versionPos = -1;
        int versionLength = 0;
        while (pos < end) {
            if (end - pos < 4) {
                throw new QuicTlsAlertException(50, "Truncated Hello extension header");
            }
            int type = (hello[pos] & 255) << 8 | (hello[pos + 1] & 255);
            int length = (hello[pos + 2] & 255) << 8 | (hello[pos + 3] & 255);
            pos += 4;
            if (length > end - pos) {
                throw new QuicTlsAlertException(50, "Truncated Hello extension body");
            }
            if (type == EXT_SUPPORTED_VERSIONS) {
                if (versionPos >= 0) {
                    throw new QuicTlsAlertException(47, "Duplicate supported_versions");
                }
                versionPos = pos;
                versionLength = length;
            }
            pos += length;
        }
        if (versionPos < 0) {
            throw new QuicTlsAlertException(70, "QUIC requires TLS 1.3");
        }
        if (clientHello) {
            if (versionLength < 3 || (versionLength & 1) == 0 || (hello[versionPos] & 255) != versionLength - 1) {
                throw new QuicTlsAlertException(50, "Invalid ClientHello supported_versions vector");
            }
            for (int i = versionPos + 1; i < versionPos + versionLength; i += 2) {
                if (((hello[i] & 255) << 8 | (hello[i + 1] & 255)) == TLS_VERSION_13) {
                    return extensions;
                }
            }
            throw new QuicTlsAlertException(70, "Client did not offer TLS 1.3");
        }
        if (versionLength != 2) {
            throw new QuicTlsAlertException(50, "Invalid ServerHello supported_versions length");
        }
        if (((hello[versionPos] & 255) << 8 | (hello[versionPos + 1] & 255)) != TLS_VERSION_13) {
            throw new QuicTlsAlertException(47, "Server selected an unoffered TLS version");
        }
        return extensions;
    }

    static byte[] encodeAlpnProtocol(String protocol) {
        if (StringUtils.isEmpty(protocol) || protocol.length() > 255) {
            throw new IllegalArgumentException("ALPN protocol must contain 1 to 255 octets");
        }

        for (int i = 0; i < protocol.length(); i++) {
            if (protocol.charAt(i) > 255) {
                throw new IllegalArgumentException("ALPN uses byte-oriented strings, as in SSLParameters");
            }
        }

        return protocol.getBytes(StandardCharsets.ISO_8859_1);
    }

    static List<String> parseAlpnProtocols(byte[] message, int start, int end) throws QuicTlsAlertException {
        if (end > message.length || end - start < 2) {
            throw new QuicTlsAlertException(50, "Truncated ALPN list");
        }

        int length = ((message[start] & 255) << 8) | (message[start + 1] & 255);
        int pos = start + 2;
        if (length < 2 || length != end - pos) {
            throw new QuicTlsAlertException(50, "Invalid ALPN list length");
        }

        List<String> protocols = new ArrayList<>();
        while (pos < end) {
            int size = message[pos++] & 255;
            if (size == 0 || size > end - pos) {
                throw new QuicTlsAlertException(50, "Invalid ALPN protocol length");
            }

            protocols.add(new String(message, pos, size, StandardCharsets.ISO_8859_1));
            pos += size;
        }

        return protocols;
    }

    static void positionAtClientExtensions(ByteBuffer input) {
        input.position(4 + 2 + 32);
        int sessionLength = Byte.toUnsignedInt(input.get());
        input.position(input.position() + sessionLength);
        int cipherLength = Short.toUnsignedInt(input.getShort());
        input.position(input.position() + cipherLength);
        int compressionLength = Byte.toUnsignedInt(input.get());
        input.position(input.position() + compressionLength);
    }
}
