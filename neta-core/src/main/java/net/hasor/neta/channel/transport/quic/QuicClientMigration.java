/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.transport.udp.UdpTransport;

/** Owns client migration sockets, preferred-address probes and their validation futures. */
final class QuicClientMigration {
    private static final Logger                             logger               = Logger.getLogger(QuicClientMigration.class);
    private final        QuicChannelAsync                   connection;
    private final        QuicPaths                          paths;
    private              SocketAddress                      preferredAddress;
    private              SocketAddress                      validatedPreferredAddress;
    private              QuicAsyncClientChannel             clientBootstrap;
    private final        Map<DatagramChannel, UdpTransport> clientPathTransports = new HashMap<>();
    private volatile     Attempt                            localMigration;
    private volatile     QuicPeerPath                       preferredProbe;

    QuicClientMigration(QuicChannelAsync connection, QuicPaths paths, SocketAddress preferredAddress) {
        this.connection = connection;
        this.paths = paths;
        this.preferredAddress = preferredAddress;
    }

    QuicPeerPath preferredProbe() {
        return this.preferredProbe;
    }

    boolean pending() {
        return this.localMigration != null || this.preferredProbe != null;
    }

    QuicPeerPath matchResponse(byte[] response) {
        Attempt migration = this.localMigration;
        if (migration != null) {
            if (migration.preferred != null && migration.preferred.budget.matchesSentChallenge(response)) {
                return migration.preferred;
            }
            if (migration.original.budget.matchesSentChallenge(response)) {
                return migration.original;
            }
        }
        QuicPeerPath candidate = this.preferredProbe;
        return candidate != null && candidate.budget.matchesSentChallenge(response) ? candidate : null;
    }

    void retryChallenges() {
        QuicPeerPath candidate = preferredProbe;
        if (candidate != null) {
            connection.retryPathChallenge(candidate, System.nanoTime());
        }
        Attempt migration = localMigration;
        if (migration != null) {
            long now = System.nanoTime();
            connection.retryPathChallenge(migration.original, now);
            if (migration.preferred != null) {
                connection.retryPathChallenge(migration.preferred, now);
            }
        }
    }

    /** Detach under the connection lock, then close sockets and notify listeners after unlocking. */
    Runnable detach(Throwable cause, List<Runnable> pathNotifications) {
        Attempt migration = this.localMigration;
        this.localMigration = null;
        List<UdpTransport> pathTransports = new ArrayList<>(this.clientPathTransports.values());
        this.clientPathTransports.clear();
        this.clientBootstrap = null;
        QuicChannelAsync.detachPathValidation(this.preferredProbe, cause, pathNotifications);
        this.preferredProbe = null;
        return () -> {
            pathTransports.forEach(IOUtils::closeQuietly);
            if (migration != null) {
                cancelMigrationProbes(migration, cause);
                completeMigration(migration.completion, null, cause);
            }
        };
    }

    QuicPeerPath clientReceivePath(DatagramChannel socket, SocketAddress source) {
        if (this.paths.active().matches(socket, source)) {
            return this.paths.active();
        }
        Attempt migration = this.localMigration;
        if (migration != null) {
            if (migration.original.matches(socket, source)) {
                return migration.original;
            }
            if (migration.preferred != null && migration.preferred.matches(socket, source)) {
                return migration.preferred;
            }
        }
        QuicPeerPath candidate = this.preferredProbe;
        return candidate != null && candidate.matches(socket, source) ? candidate : null;
    }

    void probePreferredAddress() {
        QuicPeerPath candidate;
        byte[] challenge;
        synchronized (connection) {
            SocketAddress address = this.preferredAddress;
            if (address == null || this.localMigration != null || !connection.getHandshake().isEstablished() || connection.isClosed() || connection.getCidManager().cidForPeerAddress(this.paths.active().socket, this.paths.active().local, address, false) == null) {
                return;
            }
            this.preferredAddress = null;
            if (this.paths.active().address.equals(address)) {
                return;
            }
            try {
                this.paths.active().socket.disconnect();
            } catch (IOException failure) {
                logger.warn("Unable to probe preferred QUIC address: " + failure.getMessage());
                return;
            }
            candidate = new QuicPeerPath(this.paths.active().socket, address, new QuicPathValidator());
            this.preferredProbe = candidate;
            BasicFuture<Long> validated = new BasicFuture<>();
            validated.onFinal(result -> {
                synchronized (connection) {
                    if (preferredProbe != candidate) {
                        return;
                    }
                    preferredProbe = null;
                    if (result.getCause() == null && !connection.isClosed() && connection.getCidManager().cidForPeerAddress(candidate.socket, candidate.local, address, false) != null) {
                        validatedPreferredAddress = address;
                        connection.selectPath(candidate);
                    }
                }
            });
            challenge = candidate.budget.initiateChallenge(validated, connection.getSentPacketTracker().getPathValidationProbeTimeout());
        }
        connection.sendPathValidationChallenge(challenge, null, candidate);
    }

    void setClientBootstrap(QuicAsyncClientChannel bootstrap) {
        this.clientBootstrap = bootstrap;
    }

    boolean isClientMigrationProbe(QuicPeerPath path) {
        Attempt migration = this.localMigration;
        return migration != null && path != null && (migration.original == path || migration.preferred == path);
    }

    private boolean startClientMigration(BasicFuture<Long> completion) {
        QuicAsyncClientChannel bootstrap;
        UdpTransport socket;
        Attempt migration;
        byte[] originalChallenge;
        byte[] preferredChallenge = null;
        Runnable cancelOldPreferred = null;
        synchronized (connection) {
            bootstrap = this.clientBootstrap;
            if (this.localMigration != null) {
                completion.failed(new IOException("QUIC local path validation already in progress"));
                return true;
            }
            SocketAddress preferred = this.preferredProbe == null ? this.preferredAddress : this.preferredProbe.address;
            if (this.paths.active().address.equals(preferred)) {
                preferred = null;
            }
            // RFC 9000 §9 permits a new local address when using the validated preferred peer address.
            boolean migrationDisabled = connection.getHandshake().isPeerDisableActiveMigration() && !this.paths.active().address.equals(this.validatedPreferredAddress);
            if (bootstrap == null || !connection.isOpen() || migrationDisabled || !(this.paths.active().address instanceof InetSocketAddress remote) || remote.isUnresolved() || !connection.getCidManager().hasUnusedRemoteCids(preferred == null ? 1 : 2)) {
                return false;
            }
            try {
                socket = bootstrap.openMigrationTransport(remote, preferred);
            } catch (IOException | RuntimeException failure) {
                completion.failed(failure);
                return true;
            }

            DatagramChannel udp = socket.getChannel();
            QuicPeerPath originalPath = new QuicPeerPath(udp, this.paths.active().address, new QuicPathValidator());
            QuicPeerPath preferredPath = preferred == null ? null : new QuicPeerPath(udp, preferred, new QuicPathValidator());
            migration = new Attempt(originalPath, preferredPath, completion);
            this.localMigration = migration;
            this.clientPathTransports.put(udp, socket);
            if (this.preferredProbe != null) {
                cancelOldPreferred = this.preferredProbe.budget.prepareClose(new IOException("QUIC preferred path moved to a new local socket"));
                this.preferredProbe = null;
            }
            this.preferredAddress = null;

            long pto = connection.getSentPacketTracker().getPathValidationProbeTimeout();
            migration.originalResult.onFinal(done -> finishClientMigration(migration, false, done.getResult(), done.getCause()));
            if (preferredPath != null) {
                migration.preferredResult.onFinal(done -> finishClientMigration(migration, true, done.getResult(), done.getCause()));
                preferredChallenge = preferredPath.budget.initiateChallenge(migration.preferredResult, pto);
            }
            originalChallenge = originalPath.budget.initiateChallenge(migration.originalResult, pto);
        }
        if (cancelOldPreferred != null) {
            cancelOldPreferred.run();
        }
        try {
            bootstrap.receiveMigrationPackets(socket);
            if (preferredChallenge != null) {
                connection.sendPathValidationChallenge(preferredChallenge, null, migration.preferred);
            }
            connection.sendPathValidationChallenge(originalChallenge, null, migration.original);
        } catch (RuntimeException failure) {
            cancelMigrationProbes(migration, failure);
        }
        return true;
    }

    private void finishClientMigration(Attempt migration, boolean preferred, Long probeRtt, Throwable probeFailure) {
        List<UdpTransport> retire = new ArrayList<>();
        List<byte[]> retireCids;
        Throwable failure;
        Long rtt;
        synchronized (connection) {
            if (this.localMigration != migration) {
                return;
            }
            if (preferred) {
                migration.preferredDone = true;
                migration.preferredFailure = probeFailure;
                migration.preferredRtt = probeRtt;
            } else {
                migration.originalDone = true;
                migration.originalFailure = probeFailure;
                migration.originalRtt = probeRtt;
            }
            if (migration.preferred != null && !migration.preferredDone) {
                // A validated original path is only a fallback until the preferred result is known.
                return;
            }
            QuicPeerPath selected;
            if (migration.preferred != null && migration.preferredFailure == null) {
                selected = migration.preferred;
                failure = null;
                rtt = migration.preferredRtt;
            } else if (migration.originalDone) {
                selected = migration.original;
                failure = migration.originalFailure;
                rtt = migration.originalRtt;
            } else {
                return;
            }

            this.localMigration = null;
            if (failure == null && connection.isOpen() && connection.getCidManager().cidForPeerAddress(selected.socket, selected.local, selected.address, false) != null) {
                if (selected == migration.preferred) {
                    this.validatedPreferredAddress = selected.address;
                }
                connection.selectPath(selected);
            } else if (failure == null) {
                failure = new SoCloseException("QUIC migration path no longer available");
            }
            this.clientPathTransports.entrySet().removeIf(entry -> {
                if (entry.getKey() == this.paths.active().socket || this.paths.fallback() != null && entry.getKey() == this.paths.fallback().socket) {
                    return false;
                }
                retire.add(entry.getValue());
                return true;
            });
            retireCids = connection.retireUnusedPathCids();
        }
        cancelMigrationProbes(migration, new SoCloseException("QUIC migration path selection completed"));
        retire.forEach(IOUtils::closeQuietly);
        retireCids.forEach(frame -> connection.sendControlFrame(frame, null));
        completeMigration(migration.completion, rtt, failure);
    }

    private static void cancelMigrationProbes(Attempt migration, Throwable cause) {
        migration.original.budget.close(cause);
        if (migration.preferred != null) {
            migration.preferred.budget.close(cause);
        }
    }

    private static void completeMigration(BasicFuture<Long> completion, Long rtt, Throwable failure) {
        try {
            if (failure != null) {
                completion.failed(failure);
            } else {
                completion.completed(rtt);
            }
        } catch (Throwable callbackFailure) {
            logger.error("QUIC migration completion listener threw", callbackFailure);
        }
    }

    private static final class Attempt {
        final QuicPeerPath      original;
        final QuicPeerPath      preferred;
        final BasicFuture<Long> originalResult  = new BasicFuture<>();
        final BasicFuture<Long> preferredResult = new BasicFuture<>();
        final BasicFuture<Long> completion;

        boolean   originalDone;
        boolean   preferredDone;
        Throwable originalFailure;
        Throwable preferredFailure;
        Long      originalRtt;
        Long      preferredRtt;

        Attempt(QuicPeerPath original, QuicPeerPath preferred, BasicFuture<Long> completion) {
            this.original = original;
            this.preferred = preferred;
            this.completion = completion;
        }
    }

    /** Actively initiates connection migration, see RFC 9000 §9. */
    Future<Long> migrate() {
        BasicFuture<Long> validationFuture = new BasicFuture<>();
        if (!connection.isOpen() || !connection.getHandshake().isEstablished()) {
            validationFuture.failed(new SoCloseException("QUIC handshake not confirmed"));
            return validationFuture;
        }
        // 1. Issue a new local CID so the peer can address us with a fresh ID
        try {
            connection.offerLocalConnectionId();
        } catch (QuicStatelessResetTokens.ClosedException closed) {
            validationFuture.failed(new SoCloseException("QUIC listener closed during migration"));
            return validationFuture;
        }
        if (startClientMigration(validationFuture)) {
            return validationFuture;
        }
        // 2. Rotate to the next available remote CID
        QuicPeerPath path;
        QuicPathValidator.ChallengeAttempt challenge;
        synchronized (connection) {
            if (!connection.isOpen()) {
                validationFuture.failed(new SoCloseException("QUIC connection closed during migration"));
                return validationFuture;
            }
            path = this.paths.active();
            if (!path.needsCid) {
                synchronized (connection.getHandshake()) {
                    byte[] cid = connection.getCidManager().rotateRemoteCid(path.socket, path.local, path.address);
                    if (cid != null) {
                        connection.getHandshake().useRemoteApplicationCid(cid);
                    }
                }
            }
            challenge = path.budget.prepareChallenge(validationFuture, connection.getSentPacketTracker().getPathValidationProbeTimeout());
        }
        try {
            challenge.cancelPrevious();
        } catch (Throwable callbackFailure) {
            logger.error("QUIC superseded path validation listener threw", callbackFailure);
        }
        BasicFuture<QuicChannel> sent = new BasicFuture<>();
        sent.onFailed(failure -> {
            validationFuture.failed(failure.getCause());
            if (connection.isClosed()) {
                path.budget.close(failure.getCause());
            }
        });
        connection.sendPathValidationChallenge(challenge.frame, sent, path);
        return validationFuture;
    }
}
