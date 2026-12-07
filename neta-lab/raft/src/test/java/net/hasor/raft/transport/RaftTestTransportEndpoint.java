/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.function.Function;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.raft.transport.model.RaftMessage;
import net.hasor.raft.transport.model.RaftRequest;
import net.hasor.raft.transport.model.RaftRpcResponseDTO;

/** Drives a standalone transport the same way an application would. */
final class RaftTestTransportEndpoint implements AutoCloseable {
    private final    ScheduledThreadPoolExecutor loop = new ScheduledThreadPoolExecutor(1);
    private final    RaftTransport               transport;
    private final    boolean                     automaticTimeouts;
    private          ScheduledFuture<?>          timeoutTask;
    private volatile Semaphore                   observedSubmissions;

    public RaftTestTransportEndpoint(RaftTransportConfig config) {
        this(config, true);
    }

    public RaftTestTransportEndpoint(RaftTransportConfig config, boolean automaticTimeouts) {
        this.automaticTimeouts = automaticTimeouts;
        loop.setRemoveOnCancelPolicy(true);
        transport = new RaftTransport(config, this::deliver);
    }

    public void start(Function<RaftMessage, RaftRpcResponseDTO> handler) throws Exception {
        call(() -> {
            transport.start(handler);
            if (automaticTimeouts) {
                timeoutTask = loop.scheduleWithFixedDelay(() -> transport.checkTimeouts(System.nanoTime()), 10, 10, TimeUnit.MILLISECONDS);
            }
            return null;
        });
    }

    public Optional<Future<RaftRpcResponseDTO>> trySend(String peer, long term, RaftRequest request) throws Exception {
        return call(() -> transport.trySend(peer, term, request));
    }

    public void checkTimeouts() throws Exception {
        call(() -> {
            transport.checkTimeouts(System.nanoTime());
            return null;
        });
    }

    public void execute(Runnable task) {
        loop.execute(task);
    }

    public Semaphore observeSubmissions() {
        Semaphore observer = new Semaphore(0);
        observedSubmissions = observer;
        return observer;
    }

    private void deliver(Runnable task) {
        loop.execute(task);
        Semaphore observer = observedSubmissions;
        if (observer != null) {
            observer.release();
        }
    }

    private <T> T call(Callable<T> task) throws Exception {
        try {
            return loop.submit(task).get(5, TimeUnit.SECONDS);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof Exception exception) {
                throw exception;
            }
            if (failure.getCause() instanceof Error error) {
                throw error;
            }
            throw failure;
        }
    }

    public void closeTransport() throws Exception {
        call(() -> {
            if (timeoutTask != null) {
                timeoutTask.cancel(false);
            }
            transport.close();
            return null;
        });
    }

    @Override
    public void close() throws Exception {
        try {
            closeTransport();
        } finally {
            loop.shutdown();
        }
    }
}
