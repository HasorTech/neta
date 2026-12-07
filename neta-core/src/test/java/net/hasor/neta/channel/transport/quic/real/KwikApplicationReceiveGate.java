/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real;
import java.io.IOException;
import java.net.DatagramPacket;
import java.util.Arrays;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.cid.ConnectionIdManager;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.packet.QuicPacket;

/** Filters authenticated application datagrams before the Kwik UDP receiver can acknowledge them. */
public final class KwikApplicationReceiveGate {
    private final    KwikApplicationDatagramReader           reader;
    private          ConnectionIdManager                     connectionIds;
    private          int                                     cidLength;
    private volatile BiPredicate<QuicPacket, DatagramPacket> discard;

    public KwikApplicationReceiveGate(QuicVersion version, Role sender) {
        this(version, sender, null);
    }

    public KwikApplicationReceiveGate(QuicVersion version, Role sender, Consumer<byte[]> plaintext) {
        this.reader = new KwikApplicationDatagramReader(version, sender, plaintext);
    }

    public void secret(String label, byte[] value) {
        this.reader.secret(label, value);
    }

    public void received(QuicPacket packet) {
        this.reader.received(packet);
    }

    public void arm(QuicConnectionImpl peer, BiPredicate<QuicPacket, Integer> discard) {
        armDatagrams(peer, (packet, datagram) -> discard.test(packet, datagram.getLength()));
    }

    public void armDatagrams(QuicConnectionImpl peer, BiPredicate<QuicPacket, DatagramPacket> discard) {
        this.connectionIds = peer.getConnectionIdManager();
        this.cidLength = peer.getSourceConnectionId().length;
        this.discard = discard;
    }

    public boolean shouldDiscard(DatagramPacket datagram) throws IOException {
        var filter = this.discard;
        if (filter == null) {
            return false;
        }
        var packet = this.reader.read(datagram, this.cidLength);
        return packet != null && this.connectionIds.getActiveConnectionIds().stream().anyMatch(cid -> Arrays.equals(cid, packet.getDestinationConnectionId())) && filter.test(packet, datagram);
    }
}
