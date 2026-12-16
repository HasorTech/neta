/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.concurrent.CompletableFuture;

/**
 * The upstream receive stream has ended. Each node receives its own notification after its
 * producer has finished. Buffered input may still require decoding.
 */
public final class SoInputCloseEvent extends SoCloseEvent {
    /** Reusable remote-end signal for {@link ProtoContext#fireEventRcv}. */
    public static final SoInputCloseEvent       INSTANCE = new SoInputCloseEvent(false);
    /** Reusable local-end signal. Delivered notifications are separate instances. */
    public static final SoInputCloseEvent       LOCAL    = new SoInputCloseEvent(true);
    private final       boolean                 local;
    private             CompletableFuture<Void> completion;

    /** Create a remote input-close notification. */
    public SoInputCloseEvent() {
        this(false);
    }

    /** Create an input-close notification with the specified origin. */
    public SoInputCloseEvent(boolean local) {
        this.local = local;
    }

    /** Return true when the application explicitly stopped input with shutdownInput(). */
    public boolean isLocal() {
        return this.local;
    }

    /**
     * Defer this node's input-close completion until the returned Future completes. Call during
     * onEvent when final decoding needs further rounds or asynchronous work. Message callbacks
     * keep returning ordinary ProtoStatus values. Complete the Future after publishing all final
     * output, or publish SoInputCloseEvent from the node's receive context. Failure rejects EOF.
     * Repeated calls return the same Future. Reusable signals cannot be deferred.
     */
    public synchronized CompletableFuture<Void> defer() {
        if (this == INSTANCE || this == LOCAL) {
            throw new IllegalStateException("Defer the delivered notification, not a reusable input-close signal");
        }

        if (this.completion == null) {
            this.completion = new CompletableFuture<>();
        }
        return this.completion;
    }

    synchronized CompletableFuture<Void> completion() {
        return this.completion;
    }
}