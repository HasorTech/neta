/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.ticket;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import tech.kwik.agent15.extension.EarlyDataExtension;
import tech.kwik.agent15.extension.PreSharedKeyExtension;
import tech.kwik.agent15.extension.ServerPreSharedKeyExtension;
import tech.kwik.agent15.handshake.ClientHello;
import tech.kwik.agent15.handshake.NewSessionTicketMessage;
import tech.kwik.agent15.handshake.ServerHello;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.*;

public final class KwikServerTicketTrace extends NullLogger {
    private final List<byte[]>            tokenlessHello  = new ArrayList<>();
    private final List<byte[]>            tokenHello      = new ArrayList<>();
    final         Set<EncryptionLevel>    received        = ConcurrentHashMap.newKeySet();
    private final List<String>            streamFrames    = new ArrayList<>();
    private final Set<Long>               acked           = new HashSet<>();
    private final Map<Long, Set<Integer>> ticketsByPacket = new HashMap<>();
    CompletableFuture<Long>        transportError = new CompletableFuture<>();
    CompletableFuture<Boolean>     acceptedEarly  = new CompletableFuture<>();
    CompletableFuture<ServerHello> serverHello    = new CompletableFuture<>();
    final CompletableFuture<NewSessionTicketMessage> ticket      = new CompletableFuture<>();
    final CompletableFuture<Void>                    echoFailure = new CompletableFuture<>();

    public void failEcho(Throwable failure) {
        echoFailure.completeExceptionally(failure);
    }

    public void awaitIssuedTicketAck() throws Exception {
        awaitTicketAck(ticket.get(3, TimeUnit.SECONDS).getTicketLifetime());
    }

    public synchronized void reset() {
        tokenlessHello.clear();
        tokenHello.clear();
        received.clear();
        acked.clear();
        ticketsByPacket.clear();
        streamFrames.clear();
        serverHello = new CompletableFuture<>();
        transportError = new CompletableFuture<>();
        acceptedEarly = new CompletableFuture<>();
    }

    @Override
    public synchronized void received(Instant time, int datagram, QuicPacket packet) {
        recordStreamFrames("Kwik RX", packet);
        received.add(packet.getEncryptionLevel());
        for (var frame : packet.getFrames()) {
            if (frame instanceof tech.kwik.core.frame.ConnectionCloseFrame close && close.hasTransportError()) {
                transportError.complete(close.getErrorCode());
            }
        }
        if (packet instanceof InitialPacket initial) {
            for (var frame : packet.getFrames()) {
                if (frame instanceof CryptoFrame crypto && crypto.getOffset() == 0) {
                    byte[] token = initial.getToken();
                    (token == null || token.length == 0 ? tokenlessHello : tokenHello).add(crypto.getStreamData());
                }
            }
        }
        if (packet instanceof ShortHeaderPacket) {
            for (var frame : packet.getFrames()) {
                if (frame instanceof AckFrame ack) {
                    ack.getAckedPacketNumbers().forEach(acked::add);
                }
            }
        }
    }

    @Override
    public synchronized void sent(Instant time, List<QuicPacket> packets) {
        for (var packet : packets) {
            recordStreamFrames("Kwik TX", packet);
            for (var frame : packet.getFrames()) {
                if (frame instanceof CryptoFrame crypto) {
                    var bytes = ByteBuffer.wrap(crypto.getStreamData());
                    try {
                        if (packet.getEncryptionLevel() == EncryptionLevel.Initial && crypto.getOffset() == 0) {
                            serverHello.complete((ServerHello) ServerHello.parse(bytes, bytes.remaining()));
                        } else if (packet.getEncryptionLevel() == EncryptionLevel.Handshake && crypto.getOffset() == 0 && bytes.remaining() >= 4 && bytes.get(0) == 8) {
                            int length = 4 + (bytes.getInt(0) & 0xffffff);
                            if (length <= bytes.remaining()) {
                                var extensions = tech.kwik.agent15.handshake.EncryptedExtensions.parse(bytes, length);
                                acceptedEarly.complete(extensions.getExtensions().stream().anyMatch(EarlyDataExtension.class::isInstance));
                            }
                        } else if (packet.getEncryptionLevel() == EncryptionLevel.App) {
                            recordTickets(packet.getPacketNumber(), bytes);
                        }
                    } catch (Exception failure) {
                        serverHello.completeExceptionally(failure);
                        ticket.completeExceptionally(failure);
                    }
                }
            }
        }
    }

    private void recordStreamFrames(String direction, QuicPacket packet) {
        for (var frame : packet.getFrames()) {
            if (frame instanceof StreamFrame && streamFrames.size() < 16) {
                streamFrames.add(direction + " dcid=" + java.util.HexFormat.of().formatHex(packet.getDestinationConnectionId()) + " PN=" + packet.getPacketNumber() + " " + frame);
            }
        }
    }

    synchronized String echoHistory() {
        return streamFrames + ", Neta ACKed Kwik PNs=" + acked + ", Kwik echo callback=" + echoFailure;
    }

    private void recordTickets(long packetNumber, ByteBuffer bytes) throws Exception {
        while (bytes.remaining() >= 4) {
            int cursor = bytes.position();
            int length = (Byte.toUnsignedInt(bytes.get(cursor + 1)) << 16) | (Byte.toUnsignedInt(bytes.get(cursor + 2)) << 8) | Byte.toUnsignedInt(bytes.get(cursor + 3));
            if (length > bytes.remaining() - 4 || bytes.get(cursor) != 4) {
                return;
            }
            int lifetime = bytes.getInt(cursor + 4);
            if (lifetime >= 0 && lifetime <= 604_800) {
                ticket.complete(NewSessionTicketMessage.parse(bytes.slice(cursor, length + 4)));
            }
            ticketsByPacket.computeIfAbsent(packetNumber, ignored -> new HashSet<>()).add(lifetime);
            bytes.position(cursor + length + 4);
        }
    }

    void awaitTicketAck(int lifetime) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        do {
            synchronized (this) {
                if (ticketsByPacket.entrySet().stream().anyMatch(entry -> acked.contains(entry.getKey()) && entry.getValue().contains(lifetime))) {
                    return;
                }
            }
            Thread.sleep(5);
        } while (System.nanoTime() < deadline);
        fail("Neta did not acknowledge the ticket carrying lifetime " + Integer.toUnsignedLong(lifetime));
    }

    synchronized ClientHello firstClientHello() throws Exception {
        return ClientHello.parse(ByteBuffer.wrap(tokenlessHello.get(0)), null);
    }

    public void verify(boolean offered, boolean resumed, boolean retry) throws Exception {
        verifyHello(offered, resumed, retry);
        assertEquals(Set.of(EncryptionLevel.Initial, EncryptionLevel.Handshake, EncryptionLevel.App), received);
        echoFailure.getNow(null);
    }

    void verifyHello(boolean offered, boolean resumed, boolean retry) throws Exception {
        var selected = serverHello.get(3, TimeUnit.SECONDS).getExtensions().stream().filter(ServerPreSharedKeyExtension.class::isInstance).map(ServerPreSharedKeyExtension.class::cast).toList();
        assertEquals(resumed ? 1 : 0, selected.size());
        if (resumed) {
            assertEquals(0, selected.get(0).getSelectedIdentity());
        }
        synchronized (this) {
            assertFalse(tokenlessHello.isEmpty());
            byte[] first = tokenlessHello.get(0);
            assertEquals(retry, !tokenHello.isEmpty());
            for (byte[] bytes : tokenHello) {
                assertArrayEquals(first, bytes, "Retry must preserve ClientHello");
            }
            var hello = ClientHello.parse(ByteBuffer.wrap(first), null);
            assertEquals(offered, hello.getExtensions().stream().anyMatch(PreSharedKeyExtension.class::isInstance));
            assertFalse(hello.getExtensions().stream().anyMatch(EarlyDataExtension.class::isInstance));
        }
    }
}
