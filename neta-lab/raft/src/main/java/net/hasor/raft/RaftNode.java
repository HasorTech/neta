/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.raft.model.RaftConstants;
import net.hasor.raft.model.RaftLeadership;
import net.hasor.raft.model.RaftPeerStatus;
import net.hasor.raft.node.RaftKeyValueStore;
import net.hasor.raft.node.RaftNodeController;
import net.hasor.raft.node.consensus.RaftRoleManager;

/** One member of a replicated Raft log over Neta TCP. */
public final class RaftNode implements AutoCloseable {
    public static final int                MAX_COMMAND_BYTES  = RaftConstants.MAX_COMMAND;
    public static final int                MAX_SNAPSHOT_BYTES = RaftConstants.MAX_SNAPSHOT;
    private final       RaftNodeController controller;
    private final       RaftRoleManager    consensus;
    private final       RaftKeyValueStore  keyValues;

    RaftNode(RaftNodeController controller, RaftRoleManager consensus, RaftKeyValueStore keyValues) {
        this.controller = controller;
        this.consensus = consensus;
        this.keyValues = keyValues;
    }

    /** Returns recent local observations by remote voter ID without probing or waiting for the Raft loop. */
    public Map<String, RaftPeerStatus> peerStatus() {
        return controller.peerStatus();
    }

    public RaftLeadership leadership() {
        return controller.leadership();
    }

    /**
     * Asks the current Leader to step down and waits for a Leader in a newer term.
     * The local node remains online and can be elected again. The wait is bounded
     * by four configured maximum election intervals.
     */
    public Future<RaftLeadership> requestElection() {
        return consensus.requestElection();
    }

    /** Requests local leadership with a single election attempt. */
    public Future<RaftLeadership> requestLeader() {
        return requestLeader(0);
    }

    /**
     * Requests local leadership through an election. The retry limit excludes the
     * first attempt. Success means this node obtained a majority and became Leader.
     */
    public Future<RaftLeadership> requestLeader(int maxRetries) {
        if (maxRetries < 0) {
            throw new IllegalArgumentException("Raft leader request retry limit must be nonnegative");
        }
        return consensus.requestLeader(maxRetries);
    }

    /** Appends a command for the custom command handler. Success reports the locally applied log index. */
    public Future<Long> submit(byte[] command) {
        return submitCommand(command, 0);
    }

    /**
     * Appends a custom command only if this node is the leader in the expected term when it
     * processes the proposal. Success reports the locally applied log index.
     *
     * @see RaftNotLeaderException
     */
    public Future<Long> submit(byte[] command, long expectedTerm) {
        if (expectedTerm <= 0 || expectedTerm == Long.MAX_VALUE) {
            return Futures.buildFailed(new IllegalArgumentException("Invalid expected Raft term: " + expectedTerm));
        }
        return submitCommand(command, expectedTerm);
    }

    private Future<Long> submitCommand(byte[] command, long expectedTerm) {
        Objects.requireNonNull(command, "command");
        if (keyValues != null) {
            return Futures.buildFailed(new IllegalStateException("Use put and delete with the built-in KV store"));
        }
        if (command.length > MAX_COMMAND_BYTES) {
            return Futures.buildFailed(new IllegalArgumentException("Raft command exceeds " + MAX_COMMAND_BYTES + " bytes"));
        }
        return consensus.submit(command, expectedTerm, index -> index);
    }

    /** Writes a key on the leader and returns the log index after local application. */
    public Future<Long> put(String key, byte[] value) {
        return withKeyValues(kv -> consensus.submit(RaftKeyValueStore.putCommand(key, value), index -> index));
    }

    /** Deletes a key on the leader and returns the log index after local application. */
    public Future<Long> delete(String key) {
        return withKeyValues(kv -> consensus.submit(RaftKeyValueStore.deleteCommand(key), index -> index));
    }

    /** Reads the leader's value after a current-term barrier has committed and applied. */
    public Future<Optional<byte[]>> get(String key) {
        return withKeyValues(kv -> consensus.submit(RaftKeyValueStore.readBarrier(key), index -> kv.get(key)));
    }

    /**
     * Observes a key in this node's built-in store, including on followers.
     * The listener receives the initial value on the Raft thread before the subscription completes.
     * Close the handle to unsubscribe. A callback already selected for delivery may finish.
     */
    public Future<AutoCloseable> watch(String key, RaftWatchListener listener) {
        return withKeyValues(kv -> {
            RaftKeyValueStore.validateKey(key);
            Objects.requireNonNull(listener, "listener");
            return controller.watch(index -> kv.watch(index, key, listener::onChange));
        });
    }

    private <T> Future<T> withKeyValues(Function<RaftKeyValueStore, Future<T>> action) {
        if (keyValues == null) {
            return Futures.buildFailed(new IllegalStateException("KV operations require the built-in KV store"));
        }
        try {
            return action.apply(keyValues);
        } catch (IllegalArgumentException | NullPointerException failure) {
            return Futures.buildFailed(failure);
        }
    }

    /** Save and compact through the last locally applied index, on a leader or a follower. */
    public Future<Long> takeSnapshot() {
        return controller.takeSnapshot();
    }

    @Override
    public void close() throws IOException {
        controller.close();
    }
}
