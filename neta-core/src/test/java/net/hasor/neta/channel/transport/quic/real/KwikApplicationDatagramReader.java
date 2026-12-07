/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real;
import java.io.IOException;
import java.net.DatagramPacket;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.function.Consumer;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;

/** Reads a UDP datagram's application packet with an independent copy of Kwik's traffic keys. */
public final class KwikApplicationDatagramReader {
    private final Version    version;
    private final Role       sender;
    private final NullLogger packetLog;
    private       Aes128Gcm  inbound;
    private       long       largest = -1;

    public KwikApplicationDatagramReader(QuicVersion version, Role sender) {
        this(version, sender, null);
    }

    KwikApplicationDatagramReader(QuicVersion version, Role sender, Consumer<byte[]> plaintext) {
        this.version = Version.of(version);
        this.sender = sender;
        this.packetLog = new NullLogger() {
            @Override
            public void decrypted(String label, byte[] bytes) {
                if (plaintext != null && "Decrypted payload".equals(label)) {
                    plaintext.accept(bytes);
                }
            }
        };
    }

    public synchronized void secret(String label, byte[] value) {
        String expected = this.sender == Role.Server ? "ServerApplicationTrafficSecret: " : "ClientApplicationTrafficSecret: ";
        if (expected.equals(label)) {
            this.inbound = new Aes128Gcm(this.version, this.sender, false, value.clone(), null, this.packetLog);
        }
    }

    public synchronized void received(QuicPacket packet) {
        if (packet instanceof ShortHeaderPacket) {
            this.largest = Math.max(this.largest, packet.getPacketNumber());
        }
    }

    public synchronized ShortHeaderPacket read(DatagramPacket datagram, int cidLength) throws IOException {
        int offset = datagram.getOffset();
        if (datagram.getLength() == 0 || (datagram.getData()[offset] & 0x80) != 0) {
            return null;
        }
        if (this.inbound == null) {
            throw new IOException("Kwik application traffic keys are unavailable");
        }
        byte[] bytes = Arrays.copyOfRange(datagram.getData(), offset, offset + datagram.getLength());
        var packet = new ShortHeaderPacket(this.version);
        try {
            packet.parse(ByteBuffer.wrap(bytes), this.inbound, this.largest, this.packetLog, cidLength);
        } catch (Exception failure) {
            throw new IOException("Cannot decode protected QUIC datagram from " + datagram.getSocketAddress(), failure);
        }
        return packet;
    }
}
