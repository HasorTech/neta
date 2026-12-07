/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.util.Objects;

/** Term and vote decoded from a hard-state record. */
record RaftWalHardStateDTO(long term, String vote) {

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftWalHardStateDTO other && this.term == other.term && Objects.equals(this.vote, other.vote);
    }

    @Override
    public int hashCode() {
        int hash = Long.hashCode(this.term);
        hash = 31 * hash + Objects.hashCode(this.vote);
        return hash;
    }

    @Override
    public String toString() {
        return "RaftWalHardStateDTO[term=" + this.term + ", vote=" + this.vote + "]";
    }
}
