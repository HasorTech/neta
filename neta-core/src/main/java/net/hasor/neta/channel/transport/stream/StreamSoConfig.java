/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stream;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import net.hasor.neta.channel.SoConfig;

/** Blocking calls run on a caller-owned executor. Provide capacity for each concurrent blocking direction. */
public final class StreamSoConfig extends SoConfig {
    private final Executor                         executor;
    private       boolean                          autoClose = true;
    private       Consumer<StreamInterruptContext> onInterrupt;

    public StreamSoConfig(Executor executor) {
        super(StreamProvider.NAME);
        this.executor = Objects.requireNonNull(executor, "executor");
        this.setSoBufSize(16384, 16384);
    }

    public Executor getExecutor() {
        return this.executor;
    }

    public boolean isAutoClose() {
        return this.autoClose;
    }

    /** Set false to borrow both streams, for example System.in and System.out. */
    public void setAutoClose(boolean autoClose) {
        this.autoClose = autoClose;
    }

    public Consumer<StreamInterruptContext> getOnInterrupt() {
        return this.onInterrupt;
    }

    /** Invoked when a running read or write must be interrupted. The hook must return promptly. */
    public void setOnInterrupt(Consumer<StreamInterruptContext> onInterrupt) {
        this.onInterrupt = onInterrupt;
    }
}
