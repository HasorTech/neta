/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport.model;

public abstract class RaftRequest {
    public final RaftRpcKind kind;

    public RaftRequest(RaftRpcKind kind) {
        this.kind = kind;
    }
}
