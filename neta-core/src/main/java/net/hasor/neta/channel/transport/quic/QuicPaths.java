/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.net.SocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.ArrayList;
import java.util.List;

/** Owns active, fallback and candidate paths. Mutations use the connection monitor. */
final class QuicPaths {
    private static final int MAX_UNUSABLE_MTU_PATHS = 8;

    private volatile QuicPeerPath        activePath;
    private volatile QuicPeerPath        alternatePath;
    private          QuicPeerPath        validatedFallback;
    private final    List<FailedMtuPath> unusableMtuPaths        = new ArrayList<>();
    private          long                largestNonProbingPacket = -1;
    private          boolean             pathFailureCommitted;

    QuicPaths(QuicPeerPath activePath) {
        this.activePath = activePath;
    }

    QuicPeerPath active() {
        return this.activePath;
    }

    QuicPeerPath alternate() {
        return this.alternatePath;
    }

    QuicPeerPath fallback() {
        return this.validatedFallback;
    }

    void use(QuicPeerPath path) {
        this.activePath = path;
    }

    void retainActiveAsFallback() {
        this.validatedFallback = this.activePath;
    }

    void retainActiveAsAlternate() {
        this.alternatePath = this.activePath;
    }

    void forget(QuicPeerPath path) {
        if (this.validatedFallback == path) {
            this.validatedFallback = null;
        }
        if (this.alternatePath == path) {
            this.alternatePath = null;
        }
    }

    void clearAlternates() {
        this.alternatePath = null;
        clearFallback();
        this.unusableMtuPaths.clear();
    }

    void clearFallback() {
        this.validatedFallback = null;
    }

    boolean failed() {
        return this.pathFailureCommitted;
    }

    void commitFailure() {
        this.pathFailureCommitted = true;
    }

    QuicPeerPath fallbackFor(QuicPeerPath failed) {
        QuicPeerPath fallback = this.validatedFallback;
        return fallback != null && fallback != failed && !mtuUnusable(fallback) ? fallback : null;
    }

    QuicPeerPath incoming(DatagramChannel socket, SocketAddress local, SocketAddress address) {
        if (this.activePath.matches(socket, local, address)) {
            return this.activePath;
        }
        if (this.validatedFallback != null && this.validatedFallback.matches(socket, local, address)) {
            return this.validatedFallback;
        }
        if (this.alternatePath == null || !this.alternatePath.matches(socket, local, address)) {
            QuicPathValidator budget = new QuicPathValidator();
            budget.onMigrationStart(null);
            this.alternatePath = new QuicPeerPath(socket, local, address, budget);
        }
        return this.alternatePath;
    }

    boolean selectsPeerPath(QuicPeerPath source, long packetNumber, byte[] payload, byte[] localCid) throws QuicException {
        if (this.pathFailureCommitted || mtuUnusable(source) || this.unusableMtuPaths.size() == MAX_UNUSABLE_MTU_PATHS && source != this.activePath && source != this.validatedFallback || packetNumber <= this.largestNonProbingPacket || !QuicPacket.containsNonProbingFrame(payload)) {
            return false;
        }
        this.largestNonProbingPacket = packetNumber;
        source.lastLocalCid = localCid;
        return source != this.activePath;
    }

    void rejectMtu(QuicPeerPath path) {
        if (mtuUnusable(path)) {
            return;
        }
        this.unusableMtuPaths.removeIf(rejected -> !rejected.socket.isOpen());
        if (this.unusableMtuPaths.size() < MAX_UNUSABLE_MTU_PATHS) {
            this.unusableMtuPaths.add(new FailedMtuPath(path));
        }
    }

    private static final class FailedMtuPath {
        final DatagramChannel socket;
        final SocketAddress   local;
        final SocketAddress   address;

        FailedMtuPath(QuicPeerPath path) {
            this.socket = path.socket;
            this.local = path.local;
            this.address = path.address;
        }
    }

    boolean mtuUnusable(QuicPeerPath path) {
        for (FailedMtuPath failed : this.unusableMtuPaths) {
            if (path.matches(failed.socket, failed.local, failed.address)) {
                return true;
            }
        }
        return false;
    }
}
