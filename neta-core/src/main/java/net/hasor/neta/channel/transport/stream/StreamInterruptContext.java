/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stream;
import java.io.Closeable;
import java.io.InputStream;

/** Describes the actual blocking operation, valid for the duration of the interrupt hook. */
public final class StreamInterruptContext {
    private final StreamChannel channel;
    private final Thread        thread;
    private final Closeable     resource;
    private final long          elapsedMillis;

    StreamInterruptContext(StreamChannel channel, Thread thread, Closeable resource, long elapsedMillis) {
        this.channel = channel;
        this.thread = thread;
        this.resource = resource;
        this.elapsedMillis = elapsedMillis;
    }

    public StreamChannel getChannel() {
        return this.channel;
    }

    public Thread getThread() {
        return this.thread;
    }

    public Closeable getResource() {
        return this.resource;
    }

    public boolean isRead() {
        return this.resource instanceof InputStream;
    }

    public long getElapsedMillis() {
        return this.elapsedMillis;
    }
}
