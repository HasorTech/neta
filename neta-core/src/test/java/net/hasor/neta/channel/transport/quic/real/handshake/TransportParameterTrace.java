/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import tech.kwik.agent15.extension.ExtensionParser;
import tech.kwik.agent15.handshake.ClientHello;
import tech.kwik.agent15.handshake.EncryptedExtensions;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.tls.QuicTransportParametersExtension;

public final class TransportParameterTrace extends NullLogger {
    private final Version                                version;
    private final Role                                   sender;
    private final boolean                                observeSent;
    private final byte[]                                 message    = new byte[16_384];
    private final BitSet                                 received   = new BitSet();
    final         CompletableFuture<byte[]>              encoded    = new CompletableFuture<>();
    final         CompletableFuture<TransportParameters> parameters = new CompletableFuture<>();

    public TransportParameterTrace(QuicVersion version, Role sender) {
        this(version, sender, false);
    }

    public TransportParameterTrace(QuicVersion version, Role sender, boolean observeSent) {
        this.version = Version.of(version);
        this.sender = sender;
        this.observeSent = observeSent;
    }

    public TransportParameters awaitParameters() throws Exception {
        return awaitParameters(3);
    }

    public TransportParameters awaitParameters(int timeoutSeconds) throws Exception {
        return parameters.get(timeoutSeconds, TimeUnit.SECONDS);
    }

    @Override
    public void received(Instant time, int datagram, QuicPacket packet) {
        if (!observeSent) {
            record(packet);
        }
    }

    @Override
    public void sent(Instant time, List<QuicPacket> packets) {
        if (observeSent) {
            packets.forEach(this::record);
        }
    }

    private synchronized void record(QuicPacket packet) {
        var level = sender == Role.Server ? EncryptionLevel.Handshake : EncryptionLevel.Initial;
        if (parameters.isDone() || packet.getEncryptionLevel() != level) {
            return;
        }
        try {
            for (var frame : packet.getFrames()) {
                if (frame instanceof CryptoFrame crypto && crypto.getOffset() < message.length) {
                    int offset = (int) crypto.getOffset();
                    int length = Math.min(crypto.getLength(), message.length - offset);
                    System.arraycopy(crypto.getStreamData(), 0, message, offset, length);
                    received.set(offset, offset + length);
                }
            }

            int contiguous = received.nextClearBit(0);
            if (contiguous < 4) {
                return;
            }
            int length = 4 + ((message[1] & 0xff) << 16) + ((message[2] & 0xff) << 8) + (message[3] & 0xff);
            if (length > message.length) {
                throw new IllegalStateException("Fixture TLS message is too large");
            }
            if (contiguous >= length) {
                parameters.complete(parse(ByteBuffer.wrap(message, 0, length)));
            }
        } catch (Exception failure) {
            parameters.completeExceptionally(failure);
        }
    }

    @SuppressWarnings("removal") // Agent15 uses its legacy parser for QUIC transport parameter extensions.
    private TransportParameters parse(ByteBuffer buffer) throws Exception {
        ExtensionParser parser = (extension, context) -> {
            int code = Short.toUnsignedInt(extension.getShort(extension.position()));
            if (!QuicTransportParametersExtension.isCodepoint(version, code)) {
                return null;
            }
            var bytes = extension.duplicate();
            var raw = new byte[4 + Short.toUnsignedInt(bytes.getShort(bytes.position() + 2))];
            bytes.get(raw);
            encoded.complete(raw);
            return new QuicTransportParametersExtension(version).parse(extension, sender, this);
        };
        var extensions = sender == Role.Server ? EncryptedExtensions.parse(buffer, buffer.remaining(), parser).getExtensions() : ClientHello.parse(buffer, parser).getExtensions();
        return extensions.stream().filter(QuicTransportParametersExtension.class::isInstance).map(QuicTransportParametersExtension.class::cast).findFirst().orElseThrow().getTransportParameters();
    }
}
