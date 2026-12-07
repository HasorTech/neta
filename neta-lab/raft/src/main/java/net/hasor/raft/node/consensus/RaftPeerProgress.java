/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node.consensus;

final class RaftPeerProgress {
    final String id;
    long    nextIndex;
    long    matchIndex;
    long    snapshotIndex;
    int     snapshotOffset;
    boolean contacted;
    long    lastContact;
    boolean sent;
    long    lastSent;
    long    sentCommit;

    public RaftPeerProgress(String id) {
        this.id = id;
    }
}
