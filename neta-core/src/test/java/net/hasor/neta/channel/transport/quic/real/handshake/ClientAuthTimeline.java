/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.*;
import net.hasor.neta.channel.transport.quic.real.ticket.KwikTicketTrace;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.frame.HandshakeDoneFrame;
import tech.kwik.core.packet.QuicPacket;

/** Records local observations without altering UDP delivery. */
public final class ClientAuthTimeline {
    private record Event(long time, String message) {

        @Override
            public boolean equals(Object obj) {
                return obj instanceof Event other && this.time == other.time && Objects.equals(this.message, other.message);
            }

            @Override
            public int hashCode() {
                int hash = Long.hashCode(this.time);
                hash = 31 * hash + Objects.hashCode(this.message);
                return hash;
            }

            @Override
            public String toString() {
                return "Event[time=" + this.time + ", message=" + this.message + "]";
            }
        }

    private final Map<Integer, ArrayDeque<Event>> events = new HashMap<>();

    public void neta(java.net.SocketAddress address, String message) {
        if (address instanceof InetSocketAddress peer)
            record(peer.getPort(), "Neta " + message);
    }

    public DatagramSocket open() throws IOException {
        var socket = new DatagramSocket() {
            @Override
            public void send(DatagramPacket packet) throws IOException {
                int port = getLocalPort();
                long time = System.nanoTime();
                int hash = 1;
                for (int i = packet.getOffset(); i < packet.getOffset() + packet.getLength(); i++) {
                    hash = 31 * hash + packet.getData()[i];
                }
                super.send(packet);
                record(port, time, "Kwik UDP sent to " + packet.getPort() + " bytes=" + packet.getLength() + " hash=" + hash);
            }
        };
        synchronized (this) {
            events.put(socket.getLocalPort(), new ArrayDeque<>());
        }
        return socket;
    }

    public KwikTicketTrace kwik(int port, KwikHandshakeFlightTrace flight) {
        return new KwikTicketTrace(true) {
            @Override
            public void error(String message, Throwable error) {
                var stack = new StringWriter();
                error.printStackTrace(new PrintWriter(stack));
                record(port, Thread.currentThread().getName() + " " + message + "\n" + stack);
            }

            @Override
            public void sent(Instant time, List<QuicPacket> packets) {
                super.sent(time, packets);
                packets.forEach(packet -> packet(port, "Kwik TX", packet));
                flight.sent(time, packets);
            }

            @Override
            public void received(Instant time, int datagram, QuicPacket packet) {
                super.received(time, datagram, packet);
                packet(port, "Kwik RX", packet);
            }
        };
    }

    private void packet(int port, String direction, QuicPacket packet) {
        var details = new StringBuilder(direction).append(' ').append(packet.getEncryptionLevel()).append(" pn=").append(packet.getPacketNumber());
        for (var frame : packet.getFrames()) {
            if (frame instanceof CryptoFrame crypto)
                details.append(" CRYPTO [").append(crypto.getOffset()).append(',').append(crypto.getUpToOffset()).append(')');
            if (frame instanceof HandshakeDoneFrame)
                details.append(" HANDSHAKE_DONE");
            if (frame instanceof AckFrame ack)
                details.append(" ACK ").append(ack.getAcknowledgedRanges());
        }
        record(port, details.toString());
    }

    public void record(int port, String message) {
        record(port, System.nanoTime(), message);
    }

    private synchronized void record(int port, long time, String message) {
        var timeline = events.get(port);
        if (timeline != null) {
            if (timeline.size() == 256)
                timeline.removeFirst();
            timeline.addLast(new Event(time, message));
        }
    }

    public synchronized String render(int port) {
        var timeline = events.get(port);
        long start = timeline.stream().mapToLong(Event::time).min().orElse(0);
        var output = new StringBuilder("Client authentication timeline, UDP source port ").append(port).append('\n');
        timeline.stream().sorted(Comparator.comparingLong(Event::time)).forEach(event -> output.append((event.time() - start) / 1000).append(" us ").append(event.message()).append('\n'));
        return output.toString();
    }

}
