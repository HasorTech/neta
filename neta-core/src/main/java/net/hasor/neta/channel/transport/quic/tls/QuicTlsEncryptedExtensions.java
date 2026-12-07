/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.ByteArrayOutputStream;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsHandshakeEncoding.*;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsHelloExtensions.*;

/** TLS 1.3 EncryptedExtensions framing and validation against the client's offers. */
final class QuicTlsEncryptedExtensions {
    private final String  protocol;
    private final byte[]  transportParameters;
    private final boolean earlyDataAccepted;

    private QuicTlsEncryptedExtensions(String protocol, byte[] transportParameters, boolean earlyDataAccepted) {
        this.protocol = protocol;
        this.transportParameters = transportParameters;
        this.earlyDataAccepted = earlyDataAccepted;
    }

    String getProtocol() {
        return this.protocol;
    }

    byte[] getTransportParameters() {
        return this.transportParameters;
    }

    boolean isEarlyDataAccepted() {
        return this.earlyDataAccepted;
    }

    static byte[] encode(String selectedAlpn, boolean acknowledgeSni, boolean early, byte[] tpBytes) throws Exception {
        ByteArrayOutputStream exts = new ByteArrayOutputStream(256);
        if (early) {
            exts.write(new byte[] { 0, EXT_EARLY_DATA, 0, 0 });
        }
        if (acknowledgeSni) {
            // RFC 6066 §3 and RFC 8446 §4.2: acknowledge use of the name in EncryptedExtensions.
            exts.write(new byte[] { 0, EXT_SERVER_NAME, 0, 0 });
        }

        byte[] alpnProto = encodeAlpnProtocol(selectedAlpn);
        int alpnListLength = 1 + alpnProto.length;
        writeUint16(exts, EXT_ALPN);
        writeUint16(exts, 2 + alpnListLength);
        writeUint16(exts, alpnListLength);
        exts.write(alpnProto.length);
        exts.writeBytes(alpnProto);
        writeUint16(exts, EXT_QUIC_TRANSPORT_PARAMS);
        writeUint16(exts, tpBytes.length);
        exts.write(tpBytes);

        // Wrap it again as an EncryptedExtensions handshake message.
        byte[] extList = exts.toByteArray();
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeUint16(body, extList.length);
        body.write(extList);

        return wrapHandshakeMessage(HT_ENCRYPTED_EXTENSIONS, body.toByteArray());
    }

    static QuicTlsEncryptedExtensions decode(byte[] eeMsg, List<String> offeredProtocols, String earlyAlpn, boolean offeredSni, boolean retried, boolean compatibleResumption) throws QuicTlsAlertException {
        // eeMsg structure: type(1) + length(3) + body.
        int pos = 4;
        if (pos + 2 > eeMsg.length) {
            throw new QuicTlsAlertException(50, "Truncated EncryptedExtensions");
        }

        int extListLen = ((eeMsg[pos] & 0xFF) << 8) | (eeMsg[pos + 1] & 0xFF);
        pos += 2;
        int extEnd = pos + extListLen;
        if (extEnd != eeMsg.length) {
            throw new QuicTlsAlertException(50, "Invalid EncryptedExtensions length");
        }

        String protocol = null;
        byte[] parameters = null;
        boolean early = false;
        Set<Integer> seen = new HashSet<>();

        while (pos < extEnd) {
            if (extEnd - pos < 4) {
                throw new QuicTlsAlertException(50, "Truncated TLS extension header");
            }

            int extType = ((eeMsg[pos] & 0xFF) << 8) | (eeMsg[pos + 1] & 0xFF);
            int extLen = ((eeMsg[pos + 2] & 0xFF) << 8) | (eeMsg[pos + 3] & 0xFF);
            pos += 4;
            int extDataEnd = pos + extLen;
            if (extDataEnd > extEnd) {
                throw new QuicTlsAlertException(50, "Truncated TLS extension body");
            }
            if (!seen.add(extType)) {
                throw new QuicTlsAlertException(47, "Duplicate TLS extension");
            }

            switch (extType) {
                case EXT_EARLY_DATA:
                    if (earlyAlpn == null || retried) {
                        throw new QuicTlsAlertException(110, "Server accepted unoffered early data");
                    }
                    if (extLen != 0) {
                        throw new QuicTlsAlertException(50, "Invalid early_data acknowledgement");
                    }
                    if (!compatibleResumption) {
                        throw new QuicTlsAlertException(47, "Invalid early_data selection");
                    }
                    early = true;
                    break;
                case EXT_SERVER_NAME:
                    if (!offeredSni) {
                        throw new QuicTlsAlertException(110, "Server acknowledged an unoffered server name");
                    }
                    if (extLen != 0) {
                        throw new QuicTlsAlertException(50, "Nonempty server name acknowledgement");
                    }
                    break;
                case EXT_ALPN:
                    List<String> selected = parseAlpnProtocols(eeMsg, pos, extDataEnd);
                    if (selected.size() != 1) {
                        throw new QuicTlsAlertException(50, "Server must select exactly one ALPN protocol");
                    }
                    if (!offeredProtocols.contains(selected.get(0))) {
                        throw new QuicTlsAlertException(120, "Server selected an unoffered application protocol");
                    }
                    protocol = selected.get(0);
                    break;

                case EXT_QUIC_TRANSPORT_PARAMS:
                    parameters = new byte[extLen];
                    System.arraycopy(eeMsg, pos, parameters, 0, extLen);
                    break;

                case EXT_SUPPORTED_GROUPS:
                    validateSupportedGroups(eeMsg, pos, extLen);
                    break;
                default:
                    if (!QuicTlsExtensionContext.ENCRYPTED_EXTENSIONS.permits(extType)) {
                        throw new QuicTlsAlertException(47, "TLS extension is not permitted in EncryptedExtensions: " + extType);
                    }
                    throw new QuicTlsAlertException(110, "Unsolicited EncryptedExtensions extension: " + extType);
            }
            pos = extDataEnd;
        }
        if (!seen.contains(EXT_QUIC_TRANSPORT_PARAMS)) {
            throw new QuicTlsAlertException(109, "EncryptedExtensions is missing QUIC transport parameters");
        }
        if (!seen.contains(EXT_ALPN)) {
            throw new QuicTlsAlertException(120, "Server did not negotiate an application protocol");
        }
        if (early && !protocol.equals(earlyAlpn)) {
            throw new QuicTlsAlertException(47, "ALPN changed on early data acceptance");
        }
        return new QuicTlsEncryptedExtensions(protocol, parameters, early);
    }
}
