/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import net.hasor.cobble.function.Release;
import net.hasor.neta.bytebuf.ReferenceHolder;

/** Finishes independent HTTP ownership releases before propagating the first failure. */
final class HttpObjectCleanup {
    private HttpObjectCleanup() {
    }

    static Throwable release(Object owned, Throwable failure) {
        try {
            if (owned instanceof ReferenceHolder) {
                ((ReferenceHolder) owned).release();
            } else if (owned instanceof Release) {
                ((Release) owned).release();
            }
        } catch (RuntimeException | Error error) {
            return merge(failure, error);
        }
        return failure;
    }

    static Throwable merge(Throwable failure, Throwable error) {
        if (failure == null) {
            return error;
        }

        if (failure != error) {
            failure.addSuppressed(error);
        }
        return failure;
    }

    static void rethrow(Throwable failure) {
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        if (failure != null) {
            throw (RuntimeException) failure;
        }
    }
}
