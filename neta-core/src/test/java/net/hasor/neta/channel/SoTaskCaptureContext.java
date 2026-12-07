/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.function.Consumer;
import net.hasor.cobble.concurrent.future.Future;

/** Captures the real submission futures without changing how tasks are scheduled. */
public final class SoTaskCaptureContext extends SoContextService {
    private final Queue<Future<?>> submissions = new ArrayDeque<>();

    private final Consumer<DefaultSoTask> observer;

    public SoTaskCaptureContext() {
        this(task -> {
        });
    }

    public SoTaskCaptureContext(Consumer<DefaultSoTask> observer) {
        super(configuration(), null);
        this.observer = observer;
    }

    @Override
    public synchronized <T> Future<T> submitSoTask(DefaultSoTask task, T result) {
        Future<T> future = super.submitSoTask(task, result);
        this.submissions.add(future);
        this.observer.accept(task);
        return future;
    }

    public synchronized Future<?> nextSubmission() {
        return this.submissions.poll();
    }

    private static NetConfig configuration() {
        NetConfig config = new NetConfig();
        config.setPrintLog(false);
        config.setIoThreads(1);
        config.setTaskThreads(1);
        return config;
    }
}
