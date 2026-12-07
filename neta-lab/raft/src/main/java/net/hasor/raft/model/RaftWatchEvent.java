/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.model;
import java.util.Optional;

/** A key's value as observed at an applied log or snapshot index on this node. */
public final class RaftWatchEvent {
    private final RaftWatchKind kind;
    private final String        key;
    private final long          revision;
    private final byte[]        value;

    public RaftWatchEvent(RaftWatchKind kind, String key, long revision, byte[] value) {
        this.kind = kind;
        this.key = key;
        this.revision = revision;
        this.value = value == null ? null : value.clone();
    }

    public RaftWatchKind kind() {
        return kind;
    }

    public String key() {
        return key;
    }

    public long revision() {
        return revision;
    }

    /** Returns a copy of the value, or empty if the key is absent. */
    public Optional<byte[]> value() {
        return value == null ? Optional.empty() : Optional.of(value.clone());
    }
}
