/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.model;
import java.net.InetSocketAddress;

/** Local Raft traffic observation. Times are epoch milliseconds, zero if never observed. */
public final class RaftPeerStatus {
    private final InetSocketAddress address;
    private final Boolean           reachable;
    private final long              lastContact;
    private final long              lastFailure;

    public RaftPeerStatus(InetSocketAddress address, Boolean reachable, long lastContact, long lastFailure) {
        this.address = address;
        this.reachable = reachable;
        this.lastContact = lastContact;
        this.lastFailure = lastFailure;
    }

    public InetSocketAddress address() {
        return this.address;
    }

    /** Null when no recent request, reply or failed RPC provides evidence. */
    public Boolean reachable() {
        return this.reachable;
    }

    public long lastContact() {
        return this.lastContact;
    }

    public long lastFailure() {
        return this.lastFailure;
    }
}
