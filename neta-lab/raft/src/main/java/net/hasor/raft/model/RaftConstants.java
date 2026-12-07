/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.model;

/** Shared limits for identifiers, transport frames, log entries and snapshots. */
public interface RaftConstants {
    int MAX_CLUSTER_ID_BYTES = 256;
    int MAX_NODE_ID_BYTES    = 64;

    int MAX_FRAME      = 1024 * 1024;
    int MAX_COMMAND    = 256 * 1024;
    int MAX_ENTRIES    = 64;
    int SNAPSHOT_CHUNK = 64 * 1024;
    int MAX_SNAPSHOT   = 64 * 1024 * 1024;
}
