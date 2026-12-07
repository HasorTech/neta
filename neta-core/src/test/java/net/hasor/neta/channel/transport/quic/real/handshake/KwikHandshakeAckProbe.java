/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.SocketAddress;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import tech.kwik.agent15.TlsProtocolException;
import tech.kwik.agent15.handshake.HandshakeMessage;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.Aead;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.crypto.ConnectionSecrets;
import tech.kwik.core.crypto.CryptoStream;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.*;
import tech.kwik.core.packet.HandshakePacket;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.LongHeaderPacket;
import tech.kwik.core.packet.QuicPacket;

/** Drives ACK range confirmation while the TLS suffix is held at the tested encryption level. */
abstract class KwikHandshakeAckProbe extends KwikHandshakePrefix implements AutoCloseable {
    private final        Version                      version;
    final                EncryptionLevel              level;
    private static final long                         RESUMED_NUMBER_OFFSET = 1024;
    private final        KwikDeferredDatagramSocket   udp;
    private final        ArrayDeque<HandshakeMessage> serverFlight          = new ArrayDeque<>();
    private              CryptoStream                 serverHandshake;
    private final        boolean                      ownsSocket;
    private final        CompletableFuture<Void>      observed              = new CompletableFuture<>();
    private volatile     SocketAddress                remote;
    private              ConnectionSecrets            secrets;
    private              Role                         role;
    private              Aead                         wireKeys;
    private              long                         prefix                = -1;
    private              byte[]                       source;
    private              byte[]                       destination;
    private              QuicPacket                   prefixAck;
    private final        ArrayDeque<String>           outbound              = new ArrayDeque<>();
    private final        ArrayDeque<String>           acknowledgments       = new ArrayDeque<>();

    KwikHandshakeAckProbe(Version version, EncryptionLevel level) throws IOException {
        this(version, level, null);
    }

    KwikHandshakeAckProbe(Version version, EncryptionLevel level, KwikHandshakeAckProbe transport) throws IOException {
        super(version, level);
        this.version = version;
        this.level = level;
        this.ownsSocket = transport == null;
        this.udp = this.ownsSocket ? new KwikDeferredDatagramSocket(true) : transport.udp;
    }

    @Override
    KwikDeferredDatagramSocket socket() {
        return udp;
    }

    @Override
    synchronized void install(QuicConnectionImpl peer, Role role) {
        this.secrets = KwikConnectionTestAccess.secrets(peer);
        this.role = role;
        super.install(peer, role);
        if (role == Role.Server && level == EncryptionLevel.Initial) {
            var stream = KwikConnectionTestAccess.cryptoStream(peer, EncryptionLevel.Handshake);
            serverHandshake = stream;
            KwikConnectionTestAccess.replaceCryptoStream(peer, EncryptionLevel.Handshake, new CryptoStream(VersionHolder.with(version), EncryptionLevel.Handshake, role, this) {
                @Override
                public void add(CryptoFrame frame) throws TlsProtocolException, TransportError {
                    stream.add(frame);
                }

                @Override
                public void write(HandshakeMessage message, boolean flush) {
                    synchronized (KwikHandshakeAckProbe.this) {
                        if (observed.isDone()) {
                            stream.write(message, flush);
                        } else {
                            serverFlight.add(message);
                        }
                    }
                }
            });
        }
    }

    @Override
    public synchronized void sent(Instant time, List<QuicPacket> packets) {
        var datagram = udp.take();
        if (datagram == null) {
            return;
        }
        this.remote = datagram.getSocketAddress();
        try {
            int offset = datagram.getOffset();
            if (packets.stream().noneMatch(packet -> packet.getEncryptionLevel() == level)) {
                udp.forward(datagram);
                return;
            }
            for (var packet : packets) {
                byte[] bytes = Arrays.copyOfRange(datagram.getData(), offset, offset + packet.getSize());
                offset += packet.getSize();
                if (packet.getEncryptionLevel() != level) {
                    send(packet instanceof InitialPacket && bytes.length < 1200 ? Arrays.copyOf(bytes, 1200) : bytes);
                    continue;
                }
                if (observed.isDone()) {
                    // The probes may have advanced Neta's receive floor. Keep the stock CRYPTO stream,
                    // using fresh numbers above the synthetic sequence until this space is discarded.
                    var resumed = reencode((LongHeaderPacket) packet, packet.getPacketNumber() + RESUMED_NUMBER_OFFSET, false);
                    forward(time, resumed);
                } else if (prefix < 0 && packet.getFrames().stream().anyMatch(frame -> frame instanceof CryptoFrame crypto && crypto.getOffset() == 0 && crypto.getLength() == 2)) {
                    var first = reencode((LongHeaderPacket) packet, wirePrefixNumber(packet.getPacketNumber()), true);
                    prefix = first.getPacketNumber();
                    source = ((LongHeaderPacket) first).getSourceConnectionId();
                    reserveProbeNumbers(prefix + 1);
                    if (prefixAck != null && prefixAck.getFrames().stream().noneMatch(frame -> frame instanceof AckFrame ack && acknowledges(ack, prefix))) {
                        prefixAck = null;
                    }
                    forward(time, first);
                    if (prefixAck != null) {
                        startProbe();
                    }
                }
            }
        } catch (Exception | AssertionError failure) {
            observed.completeExceptionally(failure);
            throw new AssertionError(state(), failure);
        }
    }

    private void forward(Instant time, QuicPacket packet) throws Exception {
        byte[] bytes = packet.generatePacketBytes(wireKeys());
        record(outbound, packet.getPacketNumber() + "=" + packet.getFrames());
        super.sent(time, List.of(packet));
        send(bytes);
    }

    private QuicPacket reencode(LongHeaderPacket original, long number, boolean suppressAck) {
        List<QuicFrame> frames = original.getFrames().stream().filter(frame -> !(frame instanceof Padding) && (!suppressAck || !(frame instanceof AckFrame))).toList();
        QuicPacket packet;
        if (original instanceof InitialPacket initial) {
            packet = new InitialPacket(version, initial.getSourceConnectionId(), initial.getDestinationConnectionId(), initial.getToken(), new ArrayList<>(frames));
            packet.setPacketNumber(number);
            int padding = 1200 - packet.estimateLength(0);
            padding += 1200 - packet.estimateLength(padding);
            packet.addFrame(new Padding(padding));
        } else {
            packet = new HandshakePacket(version, original.getSourceConnectionId(), original.getDestinationConnectionId(), null);
            packet.addFrames(frames);
            packet.setPacketNumber(number);
        }
        return packet;
    }

    @Override
    public synchronized void received(Instant time, int datagram, QuicPacket packet) {
        if (observed.isDone()) {
            return;
        }
        try {
            for (var frame : packet.getFrames()) {
                if (!(frame instanceof AckFrame ack)) {
                    continue;
                }
                if (packet.getEncryptionLevel() == EncryptionLevel.Initial && acknowledges(ack, 0)) {
                    onInitialZeroAck();
                }
                if (packet.getEncryptionLevel() == level) {
                    record(acknowledgments, packet.getPacketNumber() + "=" + ack);
                    if (prefixAck == null && (prefix < 0 || acknowledges(ack, prefix))) {
                        prefixAck = packet;
                        if (prefix >= 0) {
                            startProbe();
                        }
                    } else if (prefix >= 0) {
                        inspectProbeAck(packet.getPacketNumber(), ack);
                    }
                }
            }
        } catch (Exception | AssertionError failure) {
            observed.completeExceptionally(failure);
        }
    }

    void onInitialZeroAck() throws Exception {
    }

    private void startProbe() {
        try {
            destination = ((LongHeaderPacket) prefixAck).getSourceConnectionId();
            sendProbes();
        } catch (Exception | AssertionError failure) {
            observed.completeExceptionally(failure);
        }
    }

    static boolean acknowledges(AckFrame ack, long number) {
        return ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(number));
    }

    private static void record(ArrayDeque<String> log, String entry) {
        if (log.size() == 12) {
            log.removeFirst();
        }
        log.addLast(entry);
    }

    long wirePrefixNumber(long stockNumber) {
        return stockNumber;
    }

    abstract void reserveProbeNumbers(long first);

    abstract void sendProbes() throws Exception;

    abstract void inspectProbeAck(long carrier, AckFrame ack) throws Exception;

    final byte[] protect(long number, Long acknowledged) throws Exception {
        var ping = new PingFrame();
        QuicPacket packet = level == EncryptionLevel.Initial ? new InitialPacket(version, source, destination, null, ping) : new HandshakePacket(version, source, destination, ping);
        packet.setPacketNumber(number);
        if (acknowledged != null) {
            packet.addFrame(new AckFrame(acknowledged));
        }
        if (packet instanceof InitialPacket initial) {
            initial.ensureSize(1200);
        }
        return packet.generatePacketBytes(wireKeys());
    }

    private Aead wireKeys() throws Exception {
        if (wireKeys == null) {
            var secret = secrets.getOwnAead(level).getTrafficSecret();
            wireKeys = new Aes128Gcm(version, role, false, secret, null, this);
        }
        return wireKeys;
    }

    final long peerAckCarrier() {
        return prefixAck.getPacketNumber();
    }

    final void send(byte[] payload) throws IOException {
        udp.forward(new DatagramPacket(payload, payload.length, remote));
    }

    final synchronized void finishReplay() {
        if (observed.complete(null)) {
            super.received(Instant.now(), 0, prefixAck);
            if (serverHandshake != null) {
                while (!serverFlight.isEmpty()) {
                    serverHandshake.write(serverFlight.remove(), true);
                }
            }
        }
    }

    @FunctionalInterface
    interface ProbeStep {
        void run() throws Exception;
    }

    final void afterQuietPeriod(long millis, ProbeStep step) {
        CompletableFuture.delayedExecutor(millis, TimeUnit.MILLISECONDS).execute(() -> {
            synchronized (this) {
                if (!observed.isDone() && !udp.isClosed()) {
                    try {
                        step.run();
                    } catch (Exception | AssertionError failure) {
                        observed.completeExceptionally(failure);
                    }
                }
            }
        });
    }

    synchronized String state() {
        return "prefix=" + prefix + ", acks=" + acknowledgments + ", sent=" + outbound;
    }

    final void verify() throws Exception {
        try {
            observed.get(4, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new AssertionError(state(), failure);
        }
    }

    @Override
    public void close() {
        if (ownsSocket) {
            udp.close();
        }
    }
}
