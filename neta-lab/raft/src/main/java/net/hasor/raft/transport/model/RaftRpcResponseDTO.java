/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport.model;
import java.util.Objects;

/** A reply and the replying peer's term at the time of the reply. */
public record RaftRpcResponseDTO(long term, RaftReply reply) {
    public RaftRpcResponseDTO(long term, RaftReply reply) {
        if (term <= 0 || term == Long.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid Raft reply term: " + term);
        }
        this.term = term;
        this.reply = Objects.requireNonNull(reply, "reply");
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftRpcResponseDTO other && this.term == other.term && Objects.equals(this.reply, other.reply);
    }

    @Override
    public int hashCode() {
        int hash = Long.hashCode(this.term);
        hash = 31 * hash + Objects.hashCode(this.reply);
        return hash;
    }

    @Override
    public String toString() {
        return "RaftRpcResponseDTO[term=" + this.term + ", reply=" + this.reply + "]";
    }
}
