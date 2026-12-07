/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport;
import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import net.hasor.raft.model.RaftIdUtils;

/** Identity, endpoint map and TCP deadlines of a Raft transport. */
public final class RaftTransportConfig {
    final String                         clusterId;
    final String                         nodeId;
    final Map<String, InetSocketAddress> peers;
    final int                            rpcTimeoutMillis;
    final int                            readTimeoutMillis;
    final int                            reconnectMillis;

    /** The peer map includes the local node's listening address. */
    public RaftTransportConfig(String clusterId, String nodeId,//
            Map<String, InetSocketAddress> peers, int rpcTimeoutMillis, int readTimeoutMillis, int reconnectMillis) {
        if (rpcTimeoutMillis <= 0 || readTimeoutMillis <= 0 || reconnectMillis <= 0) {
            throw new IllegalArgumentException("Raft transport deadlines must be positive");
        }

        this.clusterId = RaftIdUtils.validateClusterId(clusterId);
        this.nodeId = RaftIdUtils.validateNodeId(nodeId);
        Map<String, InetSocketAddress> endpoints = new HashMap<>();
        Objects.requireNonNull(peers, "peers").forEach((id, address) -> {
            String peer = RaftIdUtils.validateNodeId(id);
            boolean resolved = address != null && !address.isUnresolved();
            boolean usableEndpoint = resolved && address.getPort() != 0 && !address.getAddress().isAnyLocalAddress();
            if (!usableEndpoint) {
                throw new IllegalArgumentException("Raft peer " + peer + " requires a resolved TCP endpoint");
            }
            if (endpoints.putIfAbsent(peer, address) != null) {
                throw new IllegalArgumentException("Duplicate Raft peer ID: " + peer);
            }
        });

        boolean containsLocalNode = endpoints.containsKey(this.nodeId);
        boolean distinctEndpoints = new HashSet<>(endpoints.values()).size() == endpoints.size();
        if (!containsLocalNode || !distinctEndpoints) {
            throw new IllegalArgumentException("Raft peers must include the local node and have distinct endpoints");
        }

        this.peers = Map.copyOf(endpoints);
        this.rpcTimeoutMillis = rpcTimeoutMillis;
        this.readTimeoutMillis = readTimeoutMillis;
        this.reconnectMillis = reconnectMillis;
    }
}
