/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.LongFunction;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.cobble.function.Callable;
import net.hasor.cobble.function.EConsumer;
import net.hasor.cobble.function.EFunction;
import net.hasor.cobble.function.ESupplier;
import net.hasor.cobble.logging.Logger;
import net.hasor.raft.model.RaftConstants;
import net.hasor.raft.model.RaftLeadership;
import net.hasor.raft.model.RaftPeerStatus;
import net.hasor.raft.model.RaftRole;
import net.hasor.raft.storage.*;
import net.hasor.raft.transport.RaftTransport;
import net.hasor.raft.transport.RaftTransportConfig;
import net.hasor.raft.transport.model.RaftMessage;
import net.hasor.raft.transport.model.RaftRequest;
import net.hasor.raft.transport.model.RaftRpcResponseDTO;

/** Owns a node's resources and provides operations to its protocol driver. */
public final class RaftNodeController implements AutoCloseable {
    private static final int                                                          MAX_TICK_INTERVAL_MILLIS = 25;
    private static final Logger                                                       LOGGER                   = Logger.getLogger(RaftNodeController.class);
    private final        String                                                       nodeId;
    private final        List<String>                                                 peerIds;
    private final        int                                                          rpcTimeoutMillis;
    private final        RaftStore                                                    store;
    private final        RaftEventLoop                                                loop;
    private final        RaftTransport                                                transport;
    private final        RaftApplication                                              application;
    private final        ExecutorService                                              checkpointWorker;
    private final        Deque<PendingOperation<Long>>                                snapshotRequests         = new ArrayDeque<>();
    private final        Consumer<RaftLeadership>                                     leadershipListener;
    private final        BiFunction<RaftLeadership, Long, ? extends RuntimeException> notLeader;
    private final        RaftClientRequests                                           clientRequests           = new RaftClientRequests();
    private final        Object                                                       lifecycle                = new Object();
    private final        BasicFuture<Void>                                            stopped                  = new BasicFuture<>();
    private volatile     RaftLeadership                                               leadership;
    private volatile     Throwable                                                    stopping;
    // Guarded by lifecycle during startup and admission.
    private              Consumer<Throwable>                                          releaseProtocol;
    private              boolean                                                      accepting;
    // Owned by the Raft loop, including the period spent finishing a checkpoint on shutdown.
    private              boolean                                                      checkpointInProgress;

    public RaftNodeController(String clusterId, String nodeId, Map<String, InetSocketAddress> voters, Path directory, int rpcTimeoutMillis, int readTimeoutMillis, int reconnectMillis, RaftApplication application, Consumer<RaftLeadership> leadershipListener, BiFunction<RaftLeadership, Long, ? extends RuntimeException> notLeader) throws IOException {
        var identity = new RaftStorageIdentityRecord(clusterId, nodeId, voters.keySet());
        this.nodeId = identity.nodeId();
        this.peerIds = identity.voters().stream().filter(id -> !id.equals(this.nodeId)).toList();
        this.rpcTimeoutMillis = rpcTimeoutMillis;
        this.leadershipListener = leadershipListener;
        this.notLeader = notLeader;
        this.application = application;
        this.store = new RaftStore(identity, directory);
        RaftEventLoop createdLoop = null;
        RaftTransport createdTransport = null;
        try {
            createdLoop = new RaftEventLoop(nodeId);
            this.loop = createdLoop;
            var transportConfig = new RaftTransportConfig(clusterId, nodeId, voters, rpcTimeoutMillis, readTimeoutMillis, reconnectMillis);
            createdTransport = new RaftTransport(transportConfig, loop::execute);
            this.transport = createdTransport;
            this.leadership = new RaftLeadership(RaftRole.FOLLOWER, store.term(), Optional.empty());
            this.checkpointWorker = Executors.newSingleThreadExecutor(action -> new Thread(action, "neta-raft-checkpoint-" + nodeId));
        } catch (Exception | Error failure) {
            try {
                closePartial(createdLoop, createdTransport);
            } catch (Exception | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            if (failure instanceof Error error) {
                throw error;
            }
            throw new IOException("Cannot prepare Raft node " + nodeId, failure);
        }
    }

    private void closePartial(RaftEventLoop createdLoop, RaftTransport createdTransport) throws IOException {
        try (RaftStore storage = store; RaftTransport network = createdTransport) {
            // Release any resources acquired before the event loop started.
        } finally {
            if (createdLoop != null) {
                createdLoop.shutdown();
            }
        }
    }

    /** Recovers the application and starts delivery to the supplied protocol operations on the node's event loop. */
    public void start(int protocolTickMillis, Callable initialize, EFunction<RaftMessage, RaftRpcResponseDTO, Exception> incoming, Callable tick, Consumer<Throwable> releaseProtocol) throws IOException {
        synchronized (lifecycle) {
            if (stopping != null || this.releaseProtocol != null) {
                throw new IllegalStateException("Raft node has already started or closed");
            }
            this.releaseProtocol = Objects.requireNonNull(releaseProtocol, "releaseProtocol");
        }
        try {
            loop.runAndWait(() -> {
                if (stopping != null) {
                    throw new IllegalStateException("Raft node is closing");
                }
                application.recover(store, clientRequests::applied);
                initialize.run();
                transport.start(message -> handle(incoming, message));
                loop.startTicks(() -> runProtocolTick(tick), tickInterval(protocolTickMillis));
                if (!peerIds.isEmpty()) {
                    loop.scheduleWithFixedDelay(this::runTransportTick, tickInterval(rpcTimeoutMillis));
                }
                synchronized (lifecycle) {
                    accepting = true;
                }
            });
        } catch (IOException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IOException("Cannot start Raft node " + nodeId, failure);
        }
    }

    private int tickInterval(int millis) {
        return Math.max(1, Math.min(MAX_TICK_INTERVAL_MILLIS, millis / 4));
    }

    private void runProtocolTick(Callable tick) {
        runSafely(tick);
        if (!checkpointInProgress && application.automaticSnapshotDue()) {
            runSafely(this::startLocalCheckpoint);
        }
    }

    private void runTransportTick() {
        runSafely(() -> transport.checkTimeouts(System.nanoTime()));
    }

    public String nodeId() {
        return nodeId;
    }

    public List<String> peerIds() {
        return peerIds;
    }

    /** Returns recent local observations by remote voter ID without probing or waiting for the Raft loop. */
    public Map<String, RaftPeerStatus> peerStatus() {
        return transport.peerStatus();
    }

    public RaftLeadership leadership() {
        return leadership;
    }

    private RaftRpcResponseDTO handle(EFunction<RaftMessage, RaftRpcResponseDTO, Exception> incoming, RaftMessage message) {
        if (stopping == null) {
            try {
                return incoming.eApply(message);
            } catch (Exception | Error failure) {
                fail(failure);
            }
        }
        return null;
    }

    public <T> Future<T> submit(byte[] command, long expectedTerm, LongFunction<T> appliedResult, EConsumer<PendingOperation<?>, Exception> propose) {
        return enqueue(Objects.requireNonNull(command, "command"), expectedTerm, appliedResult, propose);
    }

    /** Admits a protocol operation under the same lifecycle and capacity limits as client requests. */
    public <T> Future<T> control(EConsumer<PendingOperation<T>, Exception> action) {
        return enqueue(null, 0, null, action);
    }

    public Future<Long> takeSnapshot() {
        return enqueue(null, 0, null, operation -> {
            snapshotRequests.addLast(operation);
            if (!checkpointInProgress) {
                startLocalCheckpoint();
            }
        });
    }

    private void startLocalCheckpoint() throws Exception {
        int requests = snapshotRequests.size();
        long index = application.appliedIndex();
        if (index == store.log().snapshot().index()) {
            completeSnapshotRequests(requests, index, null);
            return;
        }

        long term = store.log().termAt(index);
        long compactedBytes = application.appliedLogBytes();
        ESupplier<byte[], Exception> captured = application.captureSnapshot();
        RaftCheckpoint checkpoint = store.reserveCheckpoint();
        checkpointInProgress = true;
        runCheckpoint(() -> {
            byte[] bytes = captured.eGet();
            if (bytes == null || bytes.length > RaftConstants.MAX_SNAPSHOT) {
                return null;
            }
            checkpoint.prepareSegment();
            return new RaftSnapshotRecord(index, term, bytes);
        }, snapshot -> {
            if (snapshot == null) {
                application.snapshotTooLarge();
                completeSnapshotRequests(requests, index, new IllegalArgumentException("Raft snapshot exceeds " + RaftConstants.MAX_SNAPSHOT + " bytes"));
                checkpointFinished();
            } else {
                store.stageLocalCheckpoint(checkpoint, snapshot);
                runCheckpoint(() -> {
                    checkpoint.write();
                    return snapshot;
                }, durable -> {
                    store.completeLocalCheckpoint(checkpoint);
                    application.snapshotCompleted(compactedBytes);
                    LOGGER.info("Raft local snapshot published for " + nodeId + ", index=" + durable.index() + ", term=" + durable.term());
                    completeSnapshotRequests(requests, durable.index(), stopping);
                    cleanCheckpoint(checkpoint, true);
                });
            }
        });
    }

    private void completeSnapshotRequests(int requests, long index, Throwable failure) {
        for (int i = 0; i < requests; i++) {
            PendingOperation<Long> operation = snapshotRequests.removeFirst();
            if (failure == null) {
                operation.succeed(index);
            } else {
                operation.fail(failure);
            }
        }
    }

    private <T> void runCheckpoint(ESupplier<T, Exception> work, EConsumer<T, Exception> completed) {
        checkpointWorker.execute(() -> {
            T result;
            try {
                result = work.eGet();
            } catch (Exception | Error failure) {
                loop.execute(() -> checkpointFailed(failure));
                return;
            }

            loop.execute(() -> {
                try {
                    completed.eAccept(result);
                } catch (Exception | Error failure) {
                    checkpointFailed(failure);
                }
            });
        });
    }

    private void cleanCheckpoint(RaftCheckpoint checkpoint, boolean published) {
        runCheckpoint(() -> {
            try {
                if (published) {
                    checkpoint.prune();
                } else {
                    checkpoint.discard();
                }
            } catch (IOException cleanup) {
                LOGGER.warn("Cannot remove obsolete Raft WAL files", cleanup);
            }
            return null;
        }, ignored -> checkpointFinished());
    }

    private void checkpointFinished() throws Exception {
        checkpointInProgress = false;
        if (stopping != null) {
            shutdown();
        } else if (!snapshotRequests.isEmpty()) {
            startLocalCheckpoint();
        }
    }

    private void checkpointFailed(Throwable failure) {
        checkpointInProgress = false;
        if (stopping == null) {
            fail(failure);
        } else {
            shutdown();
        }
    }

    /** Registers a local subscription alongside command application and snapshot installation. */
    public Future<AutoCloseable> watch(LongFunction<AutoCloseable> register) {
        return enqueue(null, 0, null, operation -> {
            if (operation.future().isCancelled()) {
                operation.fail(new CancellationException());
                return;
            }

            AutoCloseable subscription = register.apply(application.appliedIndex());
            if (!operation.succeed(subscription)) {
                subscription.close();
            }
        });
    }

    private <T> Future<T> enqueue(byte[] command, long expectedTerm, LongFunction<T> appliedResult, EConsumer<? super PendingOperation<T>, Exception> action) {
        synchronized (lifecycle) {
            if (stopping != null) {
                return Futures.buildFailed(stopping);
            }
            if (!accepting) {
                return Futures.buildFailed(new IllegalStateException("Raft node has not started"));
            }
            PendingOperation<T> operation = clientRequests.tryAdmit(command, expectedTerm, appliedResult);
            if (operation == null) {
                return Futures.buildFailed(new IllegalStateException("Too many pending Raft operations"));
            }
            loop.execute(() -> {
                if (stopping != null) {
                    operation.fail(stopping);
                    return;
                }
                try {
                    action.eAccept(operation);
                } catch (Exception | Error failure) {
                    fail(failure);
                    operation.fail(failure);
                }
            });
            return operation.future();
        }
    }

    public boolean canSend(String voter, long now) {
        return transport.canSend(voter, now);
    }

    public boolean trySend(String voter, long term, RaftRequest request, EConsumer<RaftRpcResponseDTO, Exception> onReply) {
        var pending = transport.trySend(voter, term, request);
        if (pending.isEmpty()) {
            return false;
        }
        pending.get().onCompleted(result -> runSafely(() -> onReply.eAccept(result.getResult())));
        return true;
    }

    public long term() {
        return store.term();
    }

    public String votedFor() {
        return store.votedFor();
    }

    public void saveTerm(long term, String vote) throws IOException {
        store.saveTerm(term, vote);
    }

    public RaftLog log() {
        return store.log();
    }

    public long commitIndex() {
        return store.commit();
    }

    public void saveCommit(long index) throws IOException {
        store.saveCommit(index);
    }

    public void replaceSuffix(long from, List<RaftLogEntryRecord> entries, long commit) throws IOException {
        store.splice(from, entries, commit);
    }

    /** Appends without advancing commit. A null command represents the leadership entry. */
    public long appendEntry(byte[] command) throws IOException {
        long index = store.log().lastIndex() + 1;
        store.splice(index, List.of(new RaftLogEntryRecord(store.term(), command)), store.commit());
        return index;
    }

    /** Tracks the proposal by its durable index before the protocol can advance commit. */
    public void appendProposal(PendingOperation<?> proposal) throws IOException {
        long index = appendEntry(proposal.takeCommand());
        clientRequests.trackProposal(index, proposal);
    }

    public void rejectNotLeader(PendingOperation<?> operation) {
        operation.fail(notLeader.apply(leadership, operation.expectedTerm()));
    }

    public void applyCommitted() throws Exception {
        application.applyCommitted(store, clientRequests::applied);
    }

    public void installSnapshot(long index, long term, List<ByteBuffer> slices, Runnable installed) throws Exception {
        if (checkpointInProgress) {
            return;
        }

        RaftLeadership sender = leadership;
        RaftCheckpoint checkpoint = store.reserveCheckpoint();
        checkpointInProgress = true;
        runCheckpoint(() -> {
            checkpoint.prepareSegment();
            int size = slices.stream().mapToInt(ByteBuffer::remaining).sum();
            ByteBuffer assembled = ByteBuffer.allocate(size);
            for (ByteBuffer slice : slices) {
                assembled.put(slice.duplicate());
            }
            return new RaftSnapshotRecord(index, term, assembled.array());
        }, snapshot -> {
            if (stopping != null || !sender.equals(leadership) || index <= store.commit()) {
                cleanCheckpoint(checkpoint, false);
                return;
            }

            store.stageIncomingCheckpoint(checkpoint, snapshot);
            runCheckpoint(() -> {
                checkpoint.write();
                return snapshot;
            }, durable -> {
                boolean published = stopping == null && sender.equals(leadership) && store.completeIncomingCheckpoint(checkpoint);
                if (published) {
                    application.restoreSnapshot(durable);
                    LOGGER.info("Raft received snapshot installed for " + nodeId + ", leader=" + sender.leaderId().orElse("?") + ", index=" + durable.index() + ", term=" + durable.term());
                    installed.run();
                }
                cleanCheckpoint(checkpoint, published);
            });
        });
    }

    public void publishLeadership(RaftRole role, String leader) {
        RaftLeadership previous = leadership;
        long term = store.term();
        boolean roleChanged = previous.role() != role;
        boolean termChanged = previous.term() != term;
        boolean leaderChanged = !Objects.equals(previous.leaderId().orElse(null), leader);
        if (!roleChanged && !termChanged && !leaderChanged) {
            return;
        }
        RaftLeadership current = new RaftLeadership(role, term, leader);
        leadership = current;
        LOGGER.info("Raft role changed for " + nodeId + ", " + previous.role() + " -> " + role + ", term=" + term + ", leader=" + current.leaderId().orElse("?"));
        try {
            leadershipListener.accept(current);
        } catch (RuntimeException failure) {
            LOGGER.warn("Raft leadership listener failed", failure);
        }
        if (previous.role() == RaftRole.LEADER && current.role() == RaftRole.FOLLOWER) {
            clientRequests.failProposals(notLeader.apply(current, 0L));
        }
    }

    private void runSafely(Callable action) {
        if (stopping == null) {
            try {
                action.run();
            } catch (Exception | Error failure) {
                fail(failure);
            }
        }
    }

    private void fail(Throwable reason) {
        LOGGER.error("Raft node " + nodeId + " stopped", reason);
        stop(reason);
    }

    private void stop(Throwable reason) {
        synchronized (lifecycle) {
            if (stopping == null) {
                stopping = reason;
                loop.execute(this::shutdown);
            }
        }
    }

    private void shutdown() {
        if (checkpointInProgress || stopped.isDone()) {
            return;
        }

        checkpointWorker.shutdown();
        completeSnapshotRequests(snapshotRequests.size(), 0, stopping);
        Throwable failure = null;
        try (RaftStore storage = store; RaftTransport network = transport; RaftApplication state = application) {
            try {
                if (releaseProtocol != null) {
                    releaseProtocol.accept(stopping);
                }
                publishLeadership(RaftRole.STOPPED, null);
            } finally {
                clientRequests.failProposals(stopping);
            }
        } catch (Exception | Error cleanup) {
            failure = cleanup;
        } finally {
            loop.shutdown();
            if (failure == null) {
                stopped.completed(null);
            } else {
                stopped.failed(failure);
            }
        }
    }

    @Override
    public void close() throws IOException {
        stop(new IllegalStateException("Raft node is closed"));
        if (loop.inEventLoop()) {
            return;
        }
        try {
            stopped.get();
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted closing Raft node", failure);
        } catch (ExecutionException failure) {
            throw new IOException("Cannot close Raft node", failure.getCause());
        }
    }

}
