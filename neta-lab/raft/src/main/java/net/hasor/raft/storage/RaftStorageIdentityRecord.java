/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.util.Collections;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import net.hasor.raft.model.RaftIdUtils;

/** Identity persisted in the WAL, independent of transport addresses and timing. */
public record RaftStorageIdentityRecord(String clusterId, String nodeId, Set<String> voters) {
    public RaftStorageIdentityRecord(String clusterId, String nodeId, Set<String> voters) {
        this.clusterId = RaftIdUtils.validateClusterId(clusterId);
        this.nodeId = RaftIdUtils.validateNodeId(nodeId);
        Set<String> members = new TreeSet<>();
        for (String voter : Objects.requireNonNull(voters, "voters")) {
            String member = RaftIdUtils.validateNodeId(voter);
            if (!members.add(member)) {
                throw new IllegalArgumentException("Duplicate Raft voter ID: " + member);
            }
        }
        if (!members.contains(this.nodeId)) {
            throw new IllegalArgumentException("Local Raft node is not a configured voter: " + this.nodeId);
        }
        this.voters = Collections.unmodifiableSet(members);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftStorageIdentityRecord other && Objects.equals(this.clusterId, other.clusterId) && Objects.equals(this.nodeId, other.nodeId) && Objects.equals(this.voters, other.voters);
    }

    @Override
    public String toString() {
        return "RaftStorageIdentityRecord[clusterId=" + this.clusterId + ", nodeId=" + this.nodeId + ", voters=" + this.voters + "]";
    }
}
