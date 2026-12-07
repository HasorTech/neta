/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.transport.quic.QuicAsyncChannelHandshake.TerminalRoute;

/** Routes local CIDs across handshake, established connection and terminal states. */
final class QuicServerRoutes {
    private final SoContextService                       context;
    private final BooleanSupplier                        listenerOpen;
    private final QuicStatelessResetTokens               resetTokens;
    /** Active QUIC connections keyed by the local Connection ID chosen by this endpoint. */
    private final Map<CidKey, QuicChannelAsync>          connectionMap      = new ConcurrentHashMap<>();
    /** In-progress handshakes keyed by Connection ID, including the local CID and the client's original DCID. */
    private final Map<CidKey, QuicAsyncChannelHandshake> handshakeMap       = new ConcurrentHashMap<>();
    private final Map<CidKey, TerminalRoute>             terminalRoutes     = new ConcurrentHashMap<>();
    private final Map<TerminalRoute, Future<?>>          terminalExpiries   = new IdentityHashMap<>();
    // Each slot owns both CID routes, even if the two CIDs coincide.
    private final Map<QuicAsyncChannelHandshake, CidKey> pendingInitialCids = new IdentityHashMap<>();
    private final int                                    pendingHandshakeLimit;

    QuicServerRoutes(SoContextService context, BooleanSupplier listenerOpen, QuicStatelessResetTokens resetTokens, int pendingHandshakeLimit) {
        this.context = context;
        this.listenerOpen = listenerOpen;
        this.resetTokens = resetTokens;
        this.pendingHandshakeLimit = pendingHandshakeLimit;
    }

    QuicChannelAsync findConnection(CidKey cid) {
        return this.connectionMap.get(cid);
    }

    QuicAsyncChannelHandshake findHandshake(CidKey cid) {
        return this.handshakeMap.get(cid);
    }

    TerminalRoute findTerminal(CidKey cid) {
        return this.terminalRoutes.get(cid);
    }

    synchronized Detached detach() {
        Detached detached = new Detached(new HashSet<>(this.handshakeMap.values()), new HashSet<>(this.connectionMap.values()), new ArrayList<>(this.terminalExpiries.values()));
        this.terminalExpiries.clear();
        this.terminalRoutes.clear();
        this.handshakeMap.clear();
        this.pendingInitialCids.clear();
        this.connectionMap.clear();
        return detached;
    }

    static final class Detached {
        final Set<QuicAsyncChannelHandshake> handshakes;
        final Set<QuicChannelAsync>          connections;
        final List<Future<?>>                expiries;

        private Detached(Set<QuicAsyncChannelHandshake> handshakes, Set<QuicChannelAsync> connections, List<Future<?>> expiries) {
            this.handshakes = handshakes;
            this.connections = connections;
            this.expiries = expiries;
        }
    }

    synchronized boolean hasHandshakeRoutes() {
        return !this.handshakeMap.isEmpty() || !this.pendingInitialCids.isEmpty();
    }

    boolean hasTerminalRoutes() {
        return !this.terminalRoutes.isEmpty();
    }

    boolean hasConnectionRoutes() {
        return !this.connectionMap.isEmpty();
    }

    synchronized boolean hasHandshakeCapacity() {
        int pending = this.pendingInitialCids.size();
        // Reserve space to convert every admitted handshake into a closing or draining route.
        return pending < this.pendingHandshakeLimit && pending + this.terminalExpiries.size() < 2L * this.pendingHandshakeLimit;
    }

    boolean registerHandshake(QuicAsyncChannelHandshake handshake, byte[] initialCid) {
        CidKey initial = new CidKey(initialCid.clone());
        synchronized (this) {
            if (!this.listenerOpen.getAsBoolean() || !hasHandshakeCapacity() || this.pendingInitialCids.containsKey(handshake) || hasRoute(initial)) {
                return false;
            }

            byte[] cid = this.resetTokens.allocateCid(handshake.getLocalCid(), value -> hasRoute(new CidKey(value)));
            if (cid == null) {
                return false;
            }

            CidKey local = new CidKey(cid);
            if (hasRoute(local) || !this.resetTokens.renewShortCid(cid)) {
                return false;
            }

            if (cid != handshake.getLocalCid()) {
                System.arraycopy(cid, 0, handshake.getLocalCid(), 0, cid.length);
            }

            this.handshakeMap.put(initial, handshake);
            this.handshakeMap.put(local, handshake);
            this.pendingInitialCids.put(handshake, initial);
            return true;
        }
    }

    // The listener holds this monitor through the lookup and the nonblocking reset write.
    boolean hasRoute(CidKey cid) {
        return this.handshakeMap.containsKey(cid) || this.connectionMap.containsKey(cid) || this.terminalRoutes.containsKey(cid);
    }

    private void unregisterHandshake(QuicAsyncChannelHandshake handshake) {
        CidKey initial = this.pendingInitialCids.remove(handshake);
        if (initial != null) {
            this.handshakeMap.remove(initial, handshake);
            this.handshakeMap.remove(new CidKey(handshake.getLocalCid()), handshake);
        }
    }

    void discardHandshake(QuicAsyncChannelHandshake handshake, TerminalRoute terminal) {
        synchronized (this) {
            CidKey initial = this.pendingInitialCids.get(handshake);
            if (initial != null && terminal != null && this.listenerOpen.getAsBoolean()) {
                CidKey local = new CidKey(handshake.getLocalCid());
                this.terminalRoutes.put(initial, terminal);
                this.terminalRoutes.put(local, terminal);
                Future<?> expiry = this.context.submitSoTask(new QuicCloseExpiry(terminal.deadline), terminal);
                this.terminalExpiries.put(terminal, expiry);
                expiry.onFinal(done -> {
                    synchronized (this) {
                        this.terminalRoutes.remove(initial, terminal);
                        this.terminalRoutes.remove(local, terminal);
                        this.terminalExpiries.remove(terminal);
                    }
                });
            }
            unregisterHandshake(handshake);
        }
    }

    boolean publishConnection(QuicAsyncChannelHandshake handshake, QuicChannelAsync connAsync) {
        // Application code can close the connection as soon as the initializer receives it.
        synchronized (connAsync) {
            if (connAsync.isClosed()) {
                return false;
            }

            CidKey localCidKey = new CidKey(handshake.getLocalCid());
            connAsync.getCidManager().setLocalRouteAllocator(candidate -> {
                synchronized (this) {
                    if (!this.listenerOpen.getAsBoolean()) {
                        return null;
                    }

                    byte[] cid = this.resetTokens.allocateCid(candidate, value -> hasRoute(new CidKey(value)) || connAsync.getCidManager().previouslyIssued(value));
                    if (cid == null) {
                        return null;
                    }

                    CidKey key = new CidKey(cid);
                    if (hasRoute(key) || !this.resetTokens.renewShortCid(cid)) {
                        return null;
                    }

                    this.connectionMap.put(key, connAsync);
                    return cid;
                }
            }, cid -> this.connectionMap.remove(new CidKey(cid), connAsync), this.resetTokens::compute);
            synchronized (this) {
                boolean published = this.listenerOpen.getAsBoolean() && //
                        this.pendingInitialCids.containsKey(handshake) && //
                        this.connectionMap.putIfAbsent(localCidKey, connAsync) == null;
                if (published) {
                    unregisterHandshake(handshake);
                }
                return published;
            }
        }
    }

    /**
     * Helper type used to wrap byte[] values as ConcurrentHashMap keys.
     */
    static final class CidKey {
        private final byte[] cid;
        private final int    hash;

        CidKey(byte[] cid) {
            this.cid = cid;
            this.hash = Arrays.hashCode(cid);
        }

        @Override
        public int hashCode() {
            return this.hash;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof CidKey)) {
                return false;
            }

            return Arrays.equals(this.cid, ((CidKey) obj).cid);
        }
    }
}
