/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.function.LongFunction;

/** Owns admission permits and proposals waiting for local application. */
final class RaftClientRequests {
    static final int MAX_PENDING = 256;

    private final Semaphore                      capacity  = new Semaphore(MAX_PENDING);
    private final Map<Long, PendingOperation<?>> proposals = new LinkedHashMap<>();

    /** Called under the node's admission lock, before enqueueing an operation. */
    public <T> PendingOperation<T> tryAdmit(byte[] command, long expectedTerm, LongFunction<T> appliedResult) {
        return capacity.tryAcquire() ? new PendingOperation<>(capacity, command, expectedTerm, appliedResult) : null;
    }

    /** Records a proposal on the Raft thread before it can be applied. */
    public void trackProposal(long index, PendingOperation<?> operation) {
        proposals.put(index, operation);
    }

    public void applied(long index) {
        PendingOperation<?> operation = proposals.remove(index);
        if (operation != null) {
            operation.applied(index);
        }
    }

    public void failProposals(Throwable reason) {
        if (proposals.isEmpty()) {
            return;
        }
        List<PendingOperation<?>> failed = List.copyOf(proposals.values());
        proposals.clear();
        failed.forEach(operation -> operation.fail(reason));
    }
}
