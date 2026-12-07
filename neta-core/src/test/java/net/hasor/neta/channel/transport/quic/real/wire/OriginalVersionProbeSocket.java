/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.wire;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.transport.quic.real.KwikInitialToken;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.ConnectionSecrets;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.Padding;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.impl.VersionHolder;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.RetryPacket;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/** Hold the selected-version server flight until its Initial ACK covers the original-version probe. */
public final class OriginalVersionProbeSocket extends DatagramSocket {
    public static final  long EARLY_PROBE = 64;
    private static final long LATE_PROBE  = EARLY_PROBE + 1;

    private final    Version                    original;
    private final    Version                    selected;
    private final    ArrayDeque<DatagramPacket> held     = new ArrayDeque<>();
    private final    AtomicInteger              retries  = new AtomicInteger();
    private final    AtomicInteger              initials = new AtomicInteger();
    private          KwikInitialToken           initialToken;
    private volatile boolean                    acked;
    private          byte[]                     secretCid;
    private          byte[]                     source;
    private          byte[]                     token;
    private          byte[]                     serverCid;
    private          SocketAddress              remote;

    public OriginalVersionProbeSocket(Version original, Version selected) throws IOException {
        super(new InetSocketAddress("127.0.0.1", 0));
        this.original = original;
        this.selected = selected;
    }

    public void setInitialToken(byte[] token) {
        this.initialToken = new KwikInitialToken(this.original, token);
    }

    public int getRetryCount() {
        return this.retries.get();
    }

    public int getInitialCount() {
        return this.initials.get();
    }

    public boolean hasProbeAcknowledgment() {
        return this.acked;
    }

    @Override
    public synchronized void send(DatagramPacket packet) throws IOException {
        if (initialToken != null)
            packet = initialToken.apply(packet);
        var bytes = ByteBuffer.wrap(packet.getData(), packet.getOffset(), packet.getLength()).slice();
        if (serverCid == null && bytes.remaining() > 6 && InitialPacket.isInitial(bytes.get(0) & 255, original.getId()) && bytes.getInt(1) == original.getId()) {
            bytes.position(5);
            secretCid = cid(bytes);
            source = cid(bytes);
            try {
                token = new byte[VariableLengthInteger.parseInt(bytes)];
            } catch (Exception e) {
                throw new IOException(e);
            }
            bytes.get(token);
            remote = packet.getSocketAddress();
        }
        super.send(packet);
    }

    @Override
    public void receive(DatagramPacket packet) throws IOException {
        int capacity = packet.getLength();
        while (!acked || held.isEmpty()) {
            packet.setLength(capacity);
            super.receive(packet);
            var bytes = ByteBuffer.wrap(packet.getData(), packet.getOffset(), packet.getLength()).slice();
            if (bytes.remaining() >= 7 && (bytes.get(0) & 0x80) != 0) {
                assertNotEquals(0, bytes.getInt(1), "unexpected Version Negotiation restart");
                int flags = bytes.get(0) & 255;
                int version = bytes.getInt(1);
                if (version == original.getId() && RetryPacket.isRetry((flags >>> 4) & 3, original))
                    retries.incrementAndGet();
                if (InitialPacket.isInitial(flags, version)) {
                    initials.incrementAndGet();
                    if (!acked && version == selected.getId())
                        inspect(bytes);
                }
            }
            if (serverCid == null || (acked && held.isEmpty()))
                return;
            byte[] data = Arrays.copyOfRange(packet.getData(), packet.getOffset(), packet.getOffset() + packet.getLength());
            held.add(new DatagramPacket(data, data.length, packet.getSocketAddress()));
        }
        var next = held.remove();
        System.arraycopy(next.getData(), 0, packet.getData(), packet.getOffset(), next.getLength());
        packet.setLength(next.getLength());
        packet.setSocketAddress(next.getSocketAddress());
    }

    private synchronized void inspect(ByteBuffer datagram) throws IOException {
        try {
            var keys = keys(selected);
            var packet = new InitialPacket(selected);
            // Kwik removes header protection in place. Preserve the datagram for its live connection.
            packet.parse(ByteBuffer.wrap(Arrays.copyOfRange(datagram.array(), datagram.arrayOffset(), datagram.arrayOffset() + datagram.remaining())), keys.getPeerAead(EncryptionLevel.Initial), 0, new NullLogger(), 0);
            if (serverCid == null) {
                serverCid = packet.getSourceConnectionId();
                probe(EARLY_PROBE);
            } else {
                acked = packet.getFrames().stream().anyMatch(f -> f instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(EARLY_PROBE)));
            }
        } catch (Exception e) {
            throw new IOException("Cannot inspect selected-version Initial", e);
        }
    }

    public void sendLateProbe() throws IOException {
        probe(LATE_PROBE);
    }

    private synchronized void probe(long number) throws IOException {
        try {
            var packet = new InitialPacket(original, source, serverCid, token, new PingFrame());
            packet.setPacketNumber(number);
            int padding = 1200 - packet.estimateLength(0);
            padding += 1200 - packet.estimateLength(padding);
            // InitialPacket estimates the token-length field as one byte, including for long Retry tokens.
            padding -= VariableLengthInteger.bytesNeeded(token.length) - 1;
            packet.addFrame(new Padding(padding));
            byte[] data = packet.generatePacketBytes(keys(original).getOwnAead(EncryptionLevel.Initial));
            assertEquals(1200, data.length);
            super.send(new DatagramPacket(data, data.length, remote));
        } catch (Exception e) {
            throw new IOException(e);
        }
    }

    private ConnectionSecrets keys(Version version) {
        var keys = new ConnectionSecrets(new VersionHolder(version), Role.Client, null, new NullLogger());
        keys.computeInitialKeys(secretCid);
        return keys;
    }

    private static byte[] cid(ByteBuffer bytes) {
        byte[] cid = new byte[bytes.get() & 255];
        bytes.get(cid);
        return cid;
    }
}
