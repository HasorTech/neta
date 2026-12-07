/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.model;
import java.util.Objects;
import java.util.Optional;

/** A local observation of leadership. The leader ID is empty until a leader is known. */
public record RaftLeadership(RaftRole role, long term, Optional<String> leaderId) {

    public RaftLeadership(RaftRole role, long term, String leaderId) {
        this(role, term, Optional.ofNullable(leaderId));
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftLeadership other && Objects.equals(this.role, other.role) && this.term == other.term && Objects.equals(this.leaderId, other.leaderId);
    }

    @Override
    public int hashCode() {
        int hash = Objects.hashCode(this.role);
        hash = 31 * hash + Long.hashCode(this.term);
        hash = 31 * hash + Objects.hashCode(this.leaderId);
        return hash;
    }

    @Override
    public String toString() {
        return "RaftLeadership[role=" + this.role + ", term=" + this.term + ", leaderId=" + this.leaderId + "]";
    }
}
