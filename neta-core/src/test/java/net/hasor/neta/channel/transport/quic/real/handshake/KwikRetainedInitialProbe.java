/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.Aead;
import tech.kwik.core.crypto.ConnectionSecrets;
import tech.kwik.core.frame.*;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.impl.VersionHolder;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.QuicPacket;
import static org.junit.jupiter.api.Assertions.*;

/** Wait for authenticated Initial ACKs while keeping the rest of the handshake flight queued. */
public final class KwikRetainedInitialProbe extends NullLogger {
    public enum Scenario {
        WRAP,
        DUPLICATE,
        EXTRA,
        COALESCED
    }

    private final        Port                                    socket;
    private final        CompletableFuture<ConnectionCloseFrame> close              = new CompletableFuture<>();
    private final        Scenario                                scenario;
    private              int                                     helloLength;
    private              byte                                    lastByte;
    private static final long                                    EXTRA_INITIAL      = 64;
    private static final long                                    FIRST_WRAP_PING    = 255;
    private static final long                                    SECOND_WRAP_PING   = 256;
    private static final int                                     MAX_HELD_DATAGRAMS = 32;
    private final        Version                                 version;
    private final        Role                                    role;
    private final        ArrayDeque<DatagramPacket>              held               = new ArrayDeque<>();
    private final        ConnectionSecrets                       keys;
    private              byte[]                                  source;
    private              SocketAddress                           remote;
    private final        ArrayDeque<DatagramPacket>              outgoingFlight     = new ArrayDeque<>();
    private              long                                    expected;
    private volatile     boolean                                 complete;

    public KwikRetainedInitialProbe(Version version, Role role, Scenario scenario) throws IOException {
        this.version = version;
        this.role = role;
        this.scenario = scenario;
        keys = new ConnectionSecrets(new VersionHolder(version), role, null, this);
        socket = new Port();
    }

    public DatagramSocket socket() {
        return this.socket;
    }

    public boolean isComplete() {
        return this.complete;
    }

    public boolean hasClose() {
        return this.close.isDone();
    }

    public ConnectionCloseFrame awaitClose() throws Exception {
        return this.close.get(3, TimeUnit.SECONDS);
    }

    @Override
    public synchronized void sent(Instant time, List<QuicPacket> packets) {
        var datagram = socket.take();
        if (datagram == null) {
            return;
        }
        try {
            if (complete) {
                socket.forward(datagram);
                return;
            }
            var bytes = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength()).slice();
            var later = ByteBuffer.allocate(bytes.remaining());
            for (var packet : packets) {
                int length = packet.getSize();
                if (packet instanceof InitialPacket initial) {
                    if (source == null) {
                        sendHello(initial, datagram.getSocketAddress());
                    }
                    // Keep later Kwik Initials off the wire while the fixture probes this packet space.
                } else {
                    later.put(bytes.slice(bytes.position(), length));
                }
                bytes.position(bytes.position() + length);
            }
            assertFalse(bytes.hasRemaining(), "Kwik reported only part of its datagram");
            if (later.position() > 0) {
                assertTrue(outgoingFlight.size() < MAX_HELD_DATAGRAMS, "outgoing Handshake flight exceeded the fixture bound");
                outgoingFlight.add(new DatagramPacket(later.array(), later.position(), datagram.getSocketAddress()));
            }
        } catch (IOException | tech.kwik.core.crypto.MissingKeysException failure) {
            throw new IllegalStateException(failure);
        }
    }

    private void sendHello(InitialPacket initial, SocketAddress target) throws IOException, tech.kwik.core.crypto.MissingKeysException {
        var fragment = initial.getFrames().stream().filter(CryptoFrame.class::isInstance).map(CryptoFrame.class::cast).filter(frame -> frame.getOffset() == 0).findFirst().orElseThrow();
        byte[] hello = fragment.getStreamData();
        assertEquals(role == Role.Client ? 1 : 2, hello[0]);
        assertEquals(hello.length - 4, ByteBuffer.wrap(hello).getInt() & 0xffffff);
        assertEquals(0, initial.getPacketNumber());
        source = initial.getSourceConnectionId();
        if (role == Role.Client) {
            keys.computeInitialKeys(initial.getDestinationConnectionId());
        }
        remote = target;
        helloLength = hello.length;
        lastByte = hello[hello.length - 1];

        var own = keys.getOwnAead(EncryptionLevel.Initial);
        byte[] prefix = new byte[0];
        if (scenario == Scenario.COALESCED) {
            // The invalid first packet must not affect authentication or ACKs for the stock PN 0.
            var invalid = new InitialPacket(version, source, initial.getDestinationConnectionId(), null, new PingFrame());
            invalid.setPacketNumber(EXTRA_INITIAL);
            prefix = invalid.generatePacketBytes(own);
            prefix[prefix.length - 1] ^= 1;
        }

        var frames = new ArrayList<>(initial.getFrames());
        frames.removeIf(Padding.class::isInstance);
        var helloOnly = new InitialPacket(version, source, initial.getDestinationConnectionId(), initial.getToken(), frames);
        helloOnly.setPacketNumber(initial.getPacketNumber());
        int targetSize = 1200 - prefix.length;
        int padding = targetSize - helloOnly.estimateLength(0);
        padding += targetSize - helloOnly.estimateLength(padding);
        helloOnly.addFrame(new Padding(padding));
        byte[] protectedHello = helloOnly.generatePacketBytes(own);
        assertEquals(targetSize, protectedHello.length);
        byte[] wire = ByteBuffer.allocate(1200).put(prefix).put(protectedHello).array();
        socket.forward(new DatagramPacket(wire, wire.length, target));
    }

    private void releaseFlight() throws IOException {
        while (!outgoingFlight.isEmpty()) {
            socket.forward(outgoingFlight.remove());
        }
        complete = true;
    }

    @Override
    public void received(Instant time, int datagram, QuicPacket packet) {
        for (var frame : packet.getFrames()) {
            if (frame instanceof ConnectionCloseFrame closing)
                close.complete(closing);
        }
    }

    private final class Port extends KwikDeferredDatagramSocket {
        Port() throws IOException {
            super(true);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            while (!complete || held.isEmpty()) {
                datagram.setLength(capacity);
                super.receive(datagram);
                synchronized (KwikRetainedInitialProbe.this) {
                    if (complete)
                        return;
                    var data = Arrays.copyOfRange(datagram.getData(), datagram.getOffset(), datagram.getOffset() + datagram.getLength());
                    var header = ByteBuffer.wrap(data);
                    boolean initial = data.length >= 7 && header.getInt(1) == version.getId() && InitialPacket.isInitial(data[0] & 255, version.getId());
                    if (source == null) {
                        if (initial && role == Role.Server) {
                            byte[] destination = Arrays.copyOfRange(data, 6, 6 + (data[5] & 255));
                            keys.computeInitialKeys(destination);
                        }
                        return;
                    }
                    held.add(new DatagramPacket(data, data.length, datagram.getSocketAddress()));
                    if (initial) {
                        try {
                            inspect(ByteBuffer.wrap(data.clone()));
                        } catch (Exception e) {
                            throw new IOException("Cannot inspect Initial acknowledgment", e);
                        }
                    }
                }
            }
            var next = held.remove();
            System.arraycopy(next.getData(), 0, datagram.getData(), datagram.getOffset(), next.getLength());
            datagram.setLength(next.getLength());
            datagram.setSocketAddress(next.getSocketAddress());
        }
    }

    private void inspect(ByteBuffer data) throws Exception {
        var packet = new InitialPacket(version);
        packet.parse(data, keys.getPeerAead(EncryptionLevel.Initial), 0, this, 0);
        if (scenario == Scenario.COALESCED) {
            assertFalse(packet.getFrames().stream().anyMatch(f -> f instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(EXTRA_INITIAL))));
        }
        if (packet.getFrames().stream().noneMatch(f -> f instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(expected))))
            return;
        if (scenario == Scenario.COALESCED || expected == SECOND_WRAP_PING || (scenario == Scenario.DUPLICATE && expected == EXTRA_INITIAL)) {
            releaseFlight();
            return;
        }
        if (scenario == Scenario.WRAP) {
            expected = expected == 0 ? FIRST_WRAP_PING : SECOND_WRAP_PING;
        } else {
            expected = EXTRA_INITIAL;
        }
        var destination = packet.getSourceConnectionId();
        var own = keys.getOwnAead(EncryptionLevel.Initial);
        byte[] bytes;
        if (scenario == Scenario.WRAP) {
            bytes = wrappedPing(destination, own);
        } else {
            var frame = new CryptoFrame(version, scenario == Scenario.DUPLICATE ? helloLength - 1 : helloLength, new byte[] { lastByte });
            var probe = new InitialPacket(version, source, destination, null, frame);
            probe.setPacketNumber(expected);
            int padding = 1200 - probe.estimateLength(0);
            padding += 1200 - probe.estimateLength(padding);
            probe.addFrame(new Padding(padding));
            bytes = probe.generatePacketBytes(own);
        }
        assertEquals(1200, bytes.length);
        socket.forward(new DatagramPacket(bytes, bytes.length, remote));
        if (scenario == Scenario.EXTRA) {
            releaseFlight();
        }
    }

    // Kwik selects packet-number width from its absolute value. Exercise the two explicit wire
    // widths while using Kwik's Initial traffic keys, AEAD, and header protection unchanged.
    private byte[] wrappedPing(byte[] destination, Aead own) {
        var wire = ByteBuffer.allocate(1200);
        boolean wide = expected == FIRST_WRAP_PING;
        wire.put((byte) ((version.isV2() ? 0xd0 : 0xc0) | (wide ? 1 : 0)));
        wire.putInt(version.getId());
        wire.put((byte) destination.length).put(destination);
        wire.put((byte) source.length).put(source);
        wire.put((byte) 0);
        VariableLengthInteger.encode(wire.remaining() - 2, wire);
        int pn = wire.position();
        if (wide)
            wire.putShort((short) expected);
        else
            wire.put((byte) expected);
        byte[] plaintext = new byte[wire.remaining() - 16];
        new PingFrame().serialize(ByteBuffer.wrap(plaintext));
        var nonce = ByteBuffer.wrap(own.getIv().clone());
        int tail = nonce.limit() - Long.BYTES;
        nonce.putLong(tail, nonce.getLong(tail) ^ expected);
        wire.put(own.aeadEncrypt(Arrays.copyOf(wire.array(), wire.position()), plaintext, nonce.array()));
        var bytes = wire.array();
        var mask = own.createHeaderProtectionMask(Arrays.copyOfRange(bytes, pn + 4, pn + 20));
        bytes[0] ^= (byte) (mask[0] & 15);
        bytes[pn] ^= mask[1];
        if (wide)
            bytes[pn + 1] ^= mask[2];
        return bytes;
    }

}
