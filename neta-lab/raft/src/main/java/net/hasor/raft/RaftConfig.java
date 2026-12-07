/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.*;
import java.util.function.Consumer;
import net.hasor.raft.model.RaftApplied;
import net.hasor.raft.model.RaftIdUtils;
import net.hasor.raft.model.RaftLeadership;
import net.hasor.raft.node.RaftApplication;
import net.hasor.raft.node.RaftKeyValueStore;
import net.hasor.raft.node.RaftNodeController;
import net.hasor.raft.node.consensus.RaftRoleManager;

/** Configures and starts one member of a static voting group. Timing intervals are in milliseconds. */
public final class RaftConfig {
    private final String                         clusterId;
    private final String                         nodeId;
    private final Path                           directory;
    private final Map<String, InetSocketAddress> voters                 = new TreeMap<>();
    private       int                            heartbeatMillis        = 100;
    private       int                            electionMinMillis      = 600;
    private       int                            electionMaxMillis      = 1200;
    private       int                            rpcTimeoutMillis       = 300;
    private       int                            reconnectMillis        = 100;
    private       int                            snapshotIntervalMillis = 5 * 60 * 1000;
    private       long                           snapshotLogBytes       = 64L * 1024 * 1024;
    private       RaftCommandHandler             commandHandler;
    private       Consumer<RaftLeadership>       leadershipListener     = leadership -> {
    };
    private       Consumer<RaftApplied>          appliedListener        = applied -> {
    };

    public RaftConfig(String clusterId, String nodeId, Path directory) {
        this.clusterId = RaftIdUtils.validateClusterId(clusterId);
        this.nodeId = RaftIdUtils.validateNodeId(nodeId);
        this.directory = Objects.requireNonNull(directory, "directory").toAbsolutePath().normalize();
    }

    /** Sets the address this node binds for Raft TCP. The local node is also a voter. */
    public RaftConfig localAddress(InetSocketAddress address) {
        return voter(nodeId, address);
    }

    /** Adds a voter or replaces the TCP address for an existing voter. */
    public RaftConfig voter(String id, InetSocketAddress address) {
        String member = RaftIdUtils.validateNodeId(id);
        voters.put(member, requireEndpoint(member, address));
        return this;
    }

    /** Replaces the peer table. A local entry also sets the address this node binds. */
    public RaftConfig voters(Map<String, InetSocketAddress> addresses) {
        Map<String, InetSocketAddress> endpoints = new TreeMap<>();
        Objects.requireNonNull(addresses, "voters").forEach((id, address) -> {
            String member = RaftIdUtils.validateNodeId(id);
            if (endpoints.putIfAbsent(member, requireEndpoint(member, address)) != null) {
                throw new IllegalArgumentException("Duplicate Raft voter ID: " + member);
            }
        });

        InetSocketAddress local = voters.get(nodeId);
        if (local != null) {
            endpoints.putIfAbsent(nodeId, local);
        }
        voters.clear();
        voters.putAll(endpoints);
        return this;
    }

    public RaftConfig heartbeatMillis(int millis) {
        this.heartbeatMillis = millis;
        return this;
    }

    public RaftConfig electionTimeoutMillis(int minMillis, int maxMillis) {
        this.electionMinMillis = minMillis;
        this.electionMaxMillis = maxMillis;
        return this;
    }

    public RaftConfig rpcTimeoutMillis(int millis) {
        this.rpcTimeoutMillis = millis;
        return this;
    }

    public RaftConfig reconnectMillis(int millis) {
        this.reconnectMillis = millis;
        return this;
    }

    /**
     * Sets the automatic snapshot interval and threshold for encoded log entries applied since
     * the last snapshot. Set either value to zero to disable that trigger.
     */
    public RaftConfig withAutoSnapshot(int intervalMillis, long logBytes) {
        if (intervalMillis < 0 || logBytes < 0) {
            throw new IllegalArgumentException("Raft automatic snapshot settings must be nonnegative");
        }

        this.snapshotIntervalMillis = intervalMillis;
        this.snapshotLogBytes = logBytes;
        return this;
    }

    /** Uses the supplied handler for custom commands. A new configuration uses built-in KV. */
    public RaftConfig commandHandler(RaftCommandHandler handler) {
        this.commandHandler = Objects.requireNonNull(handler, "commandHandler");
        return this;
    }

    public RaftConfig onLeadership(Consumer<RaftLeadership> listener) {
        this.leadershipListener = Objects.requireNonNull(listener, "leadershipListener");
        return this;
    }

    public RaftConfig onApplied(Consumer<RaftApplied> listener) {
        this.appliedListener = Objects.requireNonNull(listener, "appliedListener");
        return this;
    }

    public String clusterId() {
        return clusterId;
    }

    /** Returns the canonical address ID or the configured logical ID. */
    public String nodeId() {
        return nodeId;
    }

    public Path directory() {
        return directory;
    }

    public Map<String, InetSocketAddress> voters() {
        return Collections.unmodifiableMap(new TreeMap<>(voters));
    }

    /** Validates the configuration, restores committed state and binds the local TCP address. */
    public RaftNode build() throws IOException {
        validate();
        RaftCommandHandler handler = commandHandler;
        RaftKeyValueStore keyValues = handler == null ? new RaftKeyValueStore() : null;
        RaftApplication application;
        if (keyValues != null) {
            application = new RaftApplication(keyValues, appliedListener, snapshotIntervalMillis, snapshotLogBytes);
        } else {
            application = new RaftApplication(command -> handler.apply(command.index(), command.command()), handler::prepareSnapshot, handler::restore, appliedListener, snapshotIntervalMillis, snapshotLogBytes);
        }

        int readTimeoutMillis = (int) Math.min(Integer.MAX_VALUE, 4L * electionMaxMillis);
        RaftNodeController controller = new RaftNodeController(clusterId, nodeId, voters(), directory, rpcTimeoutMillis, readTimeoutMillis, reconnectMillis, application, leadershipListener, RaftNotLeaderException::new);
        try {
            RaftRoleManager consensus = new RaftRoleManager(controller, heartbeatMillis, electionMinMillis, electionMaxMillis);
            consensus.start();
            return new RaftNode(controller, consensus, keyValues);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                controller.close();
            } catch (IOException | RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void validate() {
        if (!voters.containsKey(nodeId)) {
            throw new IllegalArgumentException("Local Raft node requires a TCP address: " + nodeId);
        }
        if (new HashSet<>(voters.values()).size() != voters.size()) {
            throw new IllegalArgumentException("Voters require distinct Raft TCP endpoints");
        }

        boolean validElectionWindow = electionMinMillis > 2L * heartbeatMillis && electionMaxMillis > electionMinMillis;
        boolean validRpcTimeout = rpcTimeoutMillis > 0 && rpcTimeoutMillis < electionMinMillis;
        if (heartbeatMillis <= 0 || !validElectionWindow || !validRpcTimeout || reconnectMillis <= 0) {
            throw new IllegalArgumentException("Invalid Raft timing");
        }
    }

    private static InetSocketAddress requireEndpoint(String member, InetSocketAddress address) {
        boolean resolved = address != null && !address.isUnresolved();
        if (!resolved || address.getPort() == 0 || address.getAddress().isAnyLocalAddress()) {
            throw new IllegalArgumentException("Voter " + member + " requires a resolved Raft TCP endpoint");
        }
        return address;
    }
}
