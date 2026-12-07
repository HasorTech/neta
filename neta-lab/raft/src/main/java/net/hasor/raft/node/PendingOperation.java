/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node;
import java.util.Objects;
import java.util.concurrent.Semaphore;
import java.util.function.LongFunction;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;

/** An admitted application request. Only its Raft thread may release the reserved slot. */
public final class PendingOperation<T> {
    private final BasicFuture<T>  future = new BasicFuture<>();
    private final Semaphore       capacity;
    private final LongFunction<T> appliedResult;
    private final long            expectedTerm;
    private       byte[]          command;
    private       boolean         resolved;

    PendingOperation(Semaphore capacity, byte[] command, long expectedTerm, LongFunction<T> appliedResult) {
        this.capacity = capacity;
        this.command = command == null ? null : command.clone();
        this.expectedTerm = expectedTerm;
        this.appliedResult = appliedResult;
    }

    /** Zero indicates a proposal without a term constraint. */
    public long expectedTerm() {
        return expectedTerm;
    }

    byte[] takeCommand() {
        byte[] copy = Objects.requireNonNull(command, "No pending command");
        command = null;
        return copy;
    }

    Future<T> future() {
        return future;
    }

    public boolean isCancelled() {
        return future.isCancelled();
    }

    void applied(long index) {
        T result;
        try {
            result = appliedResult.apply(index);
        } catch (RuntimeException | Error failure) {
            fail(failure);
            throw failure;
        }
        succeed(result);
    }

    public boolean succeed(T result) {
        if (resolved) {
            return false;
        }

        resolved = true;
        capacity.release();
        return future.completed(result);
    }

    public void fail(Throwable failure) {
        if (!resolved) {
            resolved = true;
            command = null;
            capacity.release();
            future.failed(failure);
        }
    }
}
