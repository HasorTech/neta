/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicBoolean;
import tech.kwik.agent15.TlsConstants.HandshakeType;
import tech.kwik.agent15.TlsProtocolException;
import tech.kwik.agent15.handshake.HandshakeMessage;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.CryptoStream;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.impl.*;
import tech.kwik.core.log.NullLogger;
import static org.junit.jupiter.api.Assertions.assertEquals;

public final class KwikAuthenticationFlight {
    private KwikAuthenticationFlight() {
    }

    public static void install(QuicConnectionImpl peer, QuicVersion version, boolean client, String mode, AtomicBoolean altered) {
        var original = KwikConnectionTestAccess.cryptoStream(peer, EncryptionLevel.Handshake);
        KwikConnectionTestAccess.replaceCryptoStream(peer, EncryptionLevel.Handshake, new CryptoStream(VersionHolder.with(Version.of(version)), EncryptionLevel.Handshake, client ? Role.Client : Role.Server, new NullLogger()) {
            @Override
            public void add(CryptoFrame frame) throws TlsProtocolException, TransportError {
                original.add(frame);
            }

            @Override
            public void write(HandshakeMessage message, boolean flush) {
                byte[] bytes = message.getBytes().clone();
                int type = bytes[0];
                switch (mode) {
                    case "duplicate" -> {
                        if (type == 11) {
                            original.write(message, false);
                            altered.set(true);
                        }
                    }
                    case "omit", "signature", "emptySignature", "scheme" -> {
                        if (type == 15) {
                            altered.set(true);
                            if (mode.equals("omit"))
                                return;
                            if (mode.equals("emptySignature")) {
                                bytes = Arrays.copyOf(bytes, 8);
                                bytes[1] = bytes[2] = bytes[6] = bytes[7] = 0;
                                bytes[3] = 4;
                            } else if (mode.equals("scheme")) {
                                bytes[4] = 4;
                                bytes[5] = 1;
                            } else {
                                bytes[bytes.length - 1] ^= 1;
                            }
                        }
                    }
                    case "mismatch", "short" -> {
                        if (type == 20) {
                            altered.set(true);
                            if (mode.equals("short")) {
                                bytes = Arrays.copyOf(bytes, bytes.length - 1);
                                bytes[3]--;
                            } else {
                                bytes[4] ^= 1;
                            }
                        }
                    }
                    case "emptyCertificate", "optionalEmpty", "truncatedContext", "context", "status", "status2", "alpn", "truncatedExtension", "padding", "auth" -> {
                        if (type == 11) {
                            bytes = changeLeafCertificate(bytes, mode);
                            altered.set(true);
                        }
                    }
                    default -> throw new AssertionError(mode);
                }
                byte[] wire = bytes;
                original.write(new HandshakeMessage() {
                    @Override
                    public HandshakeType getType() {
                        return message.getType();
                    }

                    @Override
                    public byte[] getBytes() {
                        return wire;
                    }
                }, flush);
            }
        });
    }

    private static byte[] changeLeafCertificate(byte[] message, String mode) {
        var hex = HexFormat.of();
        if (mode.equals("emptyCertificate") || mode.equals("optionalEmpty"))
            return hex.parseHex("0b00000400000000");
        if (mode.equals("truncatedContext"))
            return hex.parseHex("0b000004ff000000");
        assertEquals(0, message[4], "in-handshake certificate context");
        if (mode.equals("context")) {
            var changed = ByteBuffer.allocate(message.length + 1);
            changed.putInt((11 << 24) | (message.length - 3)).put((byte) 1).put((byte) 'x').put(message, 5, message.length - 5);
            return changed.array();
        }
        byte[] extension = hex.parseHex(switch (mode) {
            case "status" -> "000500050100000101";
            case "status2" -> "00110000";
            case "alpn" -> "0010000400020178";
            case "truncatedExtension" -> "00050002ff";
            case "padding" -> "00150003000000";
            case "auth" -> "00310000";
            default -> throw new AssertionError(mode);
        });
        var input = ByteBuffer.wrap(message);
        int listLength = input.getInt(4) & 0xffffff;
        int leafLength = input.getInt(7) & 0xffffff;
        int extensionOffset = 11 + leafLength;
        assertEquals(0, input.getShort(extensionOffset));
        var output = ByteBuffer.allocate(message.length + extension.length);
        output.putInt((11 << 24) | (output.capacity() - 4)).putInt(listLength + extension.length);
        output.put(message, 8, extensionOffset - 8).putShort((short) extension.length).put(extension);
        output.put(message, extensionOffset + 2, message.length - extensionOffset - 2);
        return output.array();
    }
}
