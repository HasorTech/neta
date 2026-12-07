/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.util.OptionalLong;
import net.hasor.raft.model.RaftLeadership;

/** The local node could not accept or finish the operation as the requested Leader. */
public final class RaftNotLeaderException extends IllegalStateException {
    private final RaftLeadership leadership;
    private final long           expectedTerm;

    RaftNotLeaderException(RaftLeadership leadership, long expectedTerm) {
        super(message(leadership, expectedTerm));
        this.leadership = leadership;
        this.expectedTerm = expectedTerm;
    }

    private static String message(RaftLeadership leadership, long expectedTerm) {
        String current = "Current role is " + leadership.role() + ", known leader is " + leadership.leaderId().orElse("unknown");
        if (expectedTerm == 0) {
            return current;
        }
        return "Required leader in Raft term " + expectedTerm + ". " + current + ", current term is " + leadership.term();
    }

    public RaftLeadership leadership() {
        return leadership;
    }

    /** The expected term if a term-bound proposal was rejected before append. */
    public OptionalLong expectedTerm() {
        return expectedTerm == 0 ? OptionalLong.empty() : OptionalLong.of(expectedTerm);
    }
}
