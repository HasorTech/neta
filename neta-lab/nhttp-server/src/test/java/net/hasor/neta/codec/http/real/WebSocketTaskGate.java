/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.DefaultSoTask;
import net.hasor.neta.channel.SoContextService;
import net.hasor.nhttp.server.WebSocketSession;
import net.hasor.nhttp.server.internal.DefaultWebSocketSession;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class WebSocketTaskGate implements AutoCloseable {
    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch finished;

    WebSocketTaskGate(WebSocketSession session) throws InterruptedException {
        SoContextService service = (SoContextService) ((DefaultWebSocketSession) session).getChannel().getContext();
        int threads = service.getConfig().getTaskThreads();
        if (threads < 1) {
            threads = Runtime.getRuntime().availableProcessors();
        }

        CountDownLatch entered = new CountDownLatch(threads);
        this.finished = new CountDownLatch(threads);

        // Occupy every task worker so queued sends cannot drain before the test releases them.
        for (int i = 0; i < threads; i++) {
            service.submitSoTask(new DefaultSoTask() {
                @Override
                protected void doWork(int retry) {
                    entered.countDown();
                    try {
                        assertTrue(release.await(5, TimeUnit.SECONDS), "send worker gate expired");
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(failure);
                    } finally {
                        finished.countDown();
                    }
                    finishTask();
                }
            }, null);
        }

        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS), "all send workers entered");
        } catch (InterruptedException | Error failure) {
            this.release.countDown();
            throw failure;
        }
    }

    @Override
    public void close() throws InterruptedException {
        this.release.countDown();
        assertTrue(this.finished.await(3, TimeUnit.SECONDS), "send workers released");
    }

    static void awaitQueuedTasks(WebSocketSession session) throws InterruptedException {
        // FIFO submission and one barrier per worker ensure earlier runnable tasks have finished.
        new WebSocketTaskGate(session).close();
    }
}
