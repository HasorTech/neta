/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport.model;

import java.util.Objects;

public record RaftMessage(String clusterId, String sender, long id, long term, RaftRequest request, RaftReply reply) {

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftMessage other && Objects.equals(this.clusterId, other.clusterId) && Objects.equals(this.sender, other.sender) && this.id == other.id && this.term == other.term && Objects.equals(this.request, other.request) && Objects.equals(this.reply, other.reply);
    }

    @Override
    public int hashCode() {
        int hash = Objects.hashCode(this.clusterId);
        hash = 31 * hash + Objects.hashCode(this.sender);
        hash = 31 * hash + Long.hashCode(this.id);
        hash = 31 * hash + Long.hashCode(this.term);
        hash = 31 * hash + Objects.hashCode(this.request);
        hash = 31 * hash + Objects.hashCode(this.reply);
        return hash;
    }

    @Override
    public String toString() {
        return "RaftMessage[clusterId=" + this.clusterId + ", sender=" + this.sender + ", id=" + this.id + ", term=" + this.term + ", request=" + this.request + ", reply=" + this.reply + "]";
    }
}
