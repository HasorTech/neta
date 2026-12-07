/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import tech.kwik.core.cid.SourceConnectionIdRegistry;
import tech.kwik.core.frame.NewConnectionIdFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.frame.RetireConnectionIdFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.server.impl.KwikFixtureServer;
import tech.kwik.core.server.impl.ServerConnectionImpl;
import static org.junit.jupiter.api.Assertions.*;

final class KwikRetirementBudget {
    static void verify(QuicConnectionImpl peer, KwikFixtureServer listener, Version version, KwikApplicationPacketTrace trace, KwikApplicationReceiveGate gate, boolean over) throws Exception {
        // Reserve IDs locally before announcing them in a single authenticated datagram.
        var sourceIds = peer.getConnectionIdManager().getAllConnectionIds();
        var registry = new SourceConnectionIdRegistry(peer.getSourceConnectionId().length, new NullLogger());
        var older = new ArrayList<NewConnectionIdFrame>();
        for (int i = 1; i < 32; i++) {
            var id = registry.generateNew();
            assertEquals(i, id.getSequenceNumber());
            assertNull(sourceIds.putIfAbsent(i, id));
            older.add(new NewConnectionIdFrame(version, i, 0, id.getConnectionId()));
        }
        var current = registry.generateNew();
        assertEquals(32, current.getSequenceNumber());
        assertNull(sourceIds.putIfAbsent(32, current));
        if (peer instanceof ServerConnectionImpl server)
            listener.registerIssuedConnectionId(server, current.getConnectionId());

        var retired = ConcurrentHashMap.<Integer>newKeySet();
        var retirementPackets = new ConcurrentHashMap<Long, List<Integer>>();
        var dropped = new CompletableFuture<Long>();
        var complete = new CompletableFuture<Void>();
        var reused = new CompletableFuture<Void>();
        gate.arm(peer, (packet, size) -> {
            var retires = packet.getFrames().stream().filter(RetireConnectionIdFrame.class::isInstance).map(RetireConnectionIdFrame.class::cast).toList();
            if (!retires.isEmpty()) {
                retirementPackets.put(packet.getPacketNumber(), retires.stream().map(RetireConnectionIdFrame::getSequenceNr).toList());
                if (!over && dropped.complete(packet.getPacketNumber())) {
                    return true;
                }
            }
            for (var retire : retires) {
                retired.add(retire.getSequenceNr());
                if (retire.getSequenceNr() == 16)
                    reused.complete(null);
            }
            if (retired.size() == 16)
                complete.complete(null);
            return false;
        });
        var trailing = new ArrayList<>(older.subList(0, 15));
        trailing.add(older.get(0));
        if (over)
            trailing.add(older.get(15));
        // One datagram keeps ACKs from releasing retirement credit between announcements.
        peer.send(new AnnouncementBatch(version, current.getConnectionId(), trailing), lost -> {
        }, true);
        if (over) {
            trace.assertTransportClose(9, 0x18);
            return;
        }
        dropped.get(3, TimeUnit.SECONDS);
        complete.get(5, TimeUnit.SECONDS);
        trace.sendAndAwaitAck(peer, new PingFrame());
        for (int i = 0; i < 16; i++) {
            assertTrue(retired.contains(i), () -> "retirement packets " + retirementPackets);
        }
        assertEquals(16, retired.size(), "duplicate declaration must not consume another retirement slot");
        // Separate datagrams can carry PTO copies. A single datagram may retire each CID only once.
        retirementPackets.forEach((number, sequences) -> assertEquals(sequences.size(), Set.copyOf(sequences).size(), "duplicate retirement in packet " + number));
        peer.send(older.get(15), lost -> {
        }, true);
        reused.get(3, TimeUnit.SECONDS);
        trace.sendAndAwaitAck(peer, new PingFrame());
    }

    private static final class AnnouncementBatch extends NewConnectionIdFrame {
        private final List<NewConnectionIdFrame> trailing;

        AnnouncementBatch(Version version, byte[] cid, List<NewConnectionIdFrame> trailing) {
            super(version, 32, 32, cid);
            this.trailing = trailing;
        }

        @Override
        public int getFrameLength() {
            return super.getFrameLength() + trailing.stream().mapToInt(NewConnectionIdFrame::getFrameLength).sum();
        }

        @Override
        public void serialize(ByteBuffer target) {
            super.serialize(target);
            trailing.forEach(frame -> frame.serialize(target));
        }
    }
}
