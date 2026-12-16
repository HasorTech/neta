/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.path;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.frame.Padding;
import tech.kwik.core.impl.KwikConnectionTestAccess;
import tech.kwik.core.server.impl.KwikFixtureServer;
import tech.kwik.core.server.impl.ServerConnectionImpl;

/** Serializes Kwik's validated address change with its outgoing datagram assembly. */
public class KwikMigrationSocket extends KwikDeferredDatagramSocket {
    private volatile Boundary             boundary;
    private          ServerConnectionImpl peer;

    public KwikMigrationSocket(boolean defer) throws IOException {
        super(defer);
    }

    public KwikMigrationSocket(InetSocketAddress bindAddress) throws SocketException {
        super(bindAddress, false);
    }

    public void coordinateMigration(ServerConnectionImpl peer, KwikPathValidationTrace trace) {
        this.peer = peer;
        KwikFixtureServer.afterReceive(peer, this::finishMigration);
        trace.migrationSocket = this;
    }

    void beforeMigration() {
        // Kwik reads the destination before looking up its CID. Park its sender only
        // after that datagram is assembled, while the receiver changes both together.
        if (boundary != null) {
            return;
        }
        var next = new Boundary();
        boundary = next;
        // This receive callback also processes the ACK that can reopen Kwik's send
        // window. Use a probe so the sender can reach the barrier with a full window.
        KwikConnectionTestAccess.sender(peer).sendProbe(List.of(new Padding(4)), EncryptionLevel.App);
        await(next.assembled);
    }

    private void finishMigration() {
        var current = boundary;
        if (current != null) {
            boundary = null;
            current.migrated.countDown();
        }
    }

    @Override
    public void send(DatagramPacket datagram) throws IOException {
        super.send(datagram);
        var current = boundary;
        if (current != null) {
            current.assembled.countDown();
            await(current.migrated);
        }
    }

    private static void await(CountDownLatch event) {
        try {
            if (!event.await(3, TimeUnit.SECONDS)) {
                throw new AssertionError("Kwik migration and sender failed to rendezvous");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static final class Boundary {
        final CountDownLatch assembled = new CountDownLatch(1);
        final CountDownLatch migrated  = new CountDownLatch(1);
    }
}
