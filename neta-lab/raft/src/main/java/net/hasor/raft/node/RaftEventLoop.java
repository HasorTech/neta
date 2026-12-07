/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.function.Callable;

/** Serializes node work and hands off incoming TCP events from Neta threads. */
final class RaftEventLoop {
    private final    ScheduledThreadPoolExecutor executor;
    private volatile Thread                      thread;

    public RaftEventLoop(String nodeId) {
        this.executor = new ScheduledThreadPoolExecutor(1, action -> {
            Thread worker = new Thread(action, "neta-raft-" + nodeId);
            thread = worker;
            return worker;
        });
        executor.setRemoveOnCancelPolicy(true);
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    public void execute(Runnable action) {
        executor.execute(action);
    }

    public void scheduleWithFixedDelay(Runnable action, int delayMillis) {
        executor.scheduleWithFixedDelay(action, delayMillis, delayMillis, TimeUnit.MILLISECONDS);
    }

    public void runAndWait(Callable action) throws Exception {
        var completed = new BasicFuture<Void>();
        execute(() -> {
            try {
                action.run();
                completed.completed(null);
            } catch (Exception | Error failure) {
                completed.failed(failure);
            }
        });
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    completed.get();
                    return;
                } catch (InterruptedException failure) {
                    interrupted = true;
                }
            }
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof Exception exception) {
                throw exception;
            }
            if (failure.getCause() instanceof Error error) {
                throw error;
            }
            throw failure;
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public void startTicks(Runnable tick, long intervalMillis) {
        executor.scheduleWithFixedDelay(tick, 0, intervalMillis, TimeUnit.MILLISECONDS);
    }

    public boolean inEventLoop() {
        return Thread.currentThread() == thread;
    }

    public void shutdown() {
        executor.shutdown();
    }
}
