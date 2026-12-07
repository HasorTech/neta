/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import net.hasor.raft.model.RaftWatchEvent;

/** Receives the current value and subsequent updates for a key watched with {@link RaftNode#watch(String, RaftWatchListener)}. */
@FunctionalInterface
public interface RaftWatchListener {
    /** Receives an event on the node's Raft thread. */
    void onChange(RaftWatchEvent event);
}
