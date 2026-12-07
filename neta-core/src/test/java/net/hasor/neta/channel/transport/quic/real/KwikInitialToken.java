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
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.Aead;
import tech.kwik.core.crypto.ConnectionSecrets;
import tech.kwik.core.frame.Padding;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.DecryptionException;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.impl.VersionHolder;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;

/** Supplies and observes a cached client token at the UDP boundary. */
public final class KwikInitialToken {
    private final Version version;
    private final byte[]  token;
    private       long    largest;
    private       Aead    initialKeys;

    public KwikInitialToken(Version version, byte[] token) {
        this.version = version;
        this.token = token.clone();
    }

    public DatagramPacket apply(DatagramPacket datagram) throws IOException {
        return apply(datagram, false, null);
    }

    public DatagramPacket apply(DatagramPacket datagram, boolean changeRetrySourceCid, Consumer<InitialPacket> observe) throws IOException {
        int start = datagram.getOffset();
        var header = ByteBuffer.wrap(datagram.getData(), start, datagram.getLength()).slice();
        if (header.remaining() <= 6 || header.getInt(1) != this.version.getId() || !InitialPacket.isInitial(header.get(0) & 0xff, this.version.getId())) {
            return datagram;
        }

        try {
            header.position(5);
            byte[] destination = new byte[Byte.toUnsignedInt(header.get())];
            header.get(destination);
            byte[] original = Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength());
            ByteBuffer fields = ByteBuffer.wrap(original.clone());
            var initial = new InitialPacket(this.version);
            var payload = new Payload();
            if (this.initialKeys == null)
                this.initialKeys = deriveKeys(destination);
            try {
                initial.parse(fields, this.initialKeys, this.largest, payload, 0);
            } catch (DecryptionException firstKey) {
                // A Retry changes the Initial key input. A subsequent server CID change does not.
                fields = ByteBuffer.wrap(original.clone());
                var replacementKeys = deriveKeys(destination);
                initial = new InitialPacket(this.version);
                initial.parse(fields, replacementKeys, this.largest, payload, 0);
                this.initialKeys = replacementKeys;
            }
            this.largest = Math.max(this.largest, initial.getPacketNumber());
            boolean cached = initial.getToken() == null || initial.getToken().length == 0;
            if (cached ? this.token.length == 0 : !changeRetrySourceCid) {
                if (observe != null)
                    observe.accept(initial);
                return datagram;
            }

            byte[] source = initial.getSourceConnectionId().clone();
            if (!cached && changeRetrySourceCid) {
                source[0] ^= 1;
            }
            byte[] sentToken = cached ? this.token : initial.getToken();
            var frames = initial.getFrames();
            int trim = 0;
            if (cached && !frames.isEmpty() && frames.get(frames.size() - 1) instanceof Padding padding) {
                int overhead = sentToken.length + VariableLengthInteger.bytesNeeded(sentToken.length) - 1;
                trim = Math.min(padding.getFrameLength(), overhead);
            }
            int bodyLength = payload.bytes.length - trim;
            // Keep the authenticated frame bytes. Kwik's parsed ACK has no serialization buffer.
            var body = new Padding(bodyLength) {
                @Override
                public void serialize(ByteBuffer buffer) {
                    buffer.put(payload.bytes, 0, bodyLength);
                }
            };
            var replacement = new InitialPacket(this.version, source, destination, sentToken, body);
            replacement.setPacketNumber(initial.getPacketNumber());
            byte[] prefix = replacement.generatePacketBytes(this.initialKeys);
            int tail = original.length - fields.position();
            byte[] bytes = Arrays.copyOf(prefix, prefix.length + tail);
            System.arraycopy(original, fields.position(), bytes, prefix.length, tail);
            if (observe != null) {
                var observed = new InitialPacket(this.version);
                observed.parse(ByteBuffer.wrap(prefix), this.initialKeys, this.largest, new NullLogger(), 0);
                observe.accept(observed);
            }
            return new DatagramPacket(bytes, bytes.length, datagram.getSocketAddress());
        } catch (Exception failure) {
            throw new IOException("Cannot rewrite the test client Initial: " + failure, failure);
        }
    }

    private Aead deriveKeys(byte[] destination) throws Exception {
        var secrets = new ConnectionSecrets(new VersionHolder(this.version), Role.Client, null, new NullLogger());
        secrets.computeInitialKeys(destination);
        return secrets.getOwnAead(EncryptionLevel.Initial);
    }

    private static final class Payload extends NullLogger {
        private byte[] bytes;

        @Override
        public void decrypted(String label, byte[] value) {
            if ("Decrypted payload".equals(label))
                this.bytes = value;
        }
    }
}
