/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport.model;

public final class RaftRequest4Vote extends RaftRequest {
    public final long lastIndex;
    public final long lastTerm;

    public RaftRequest4Vote(long lastIndex, long lastTerm) {
        super(RaftRpcKind.VOTE);
        this.lastIndex = lastIndex;
        this.lastTerm = lastTerm;
    }
}
