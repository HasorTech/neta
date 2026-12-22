/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;

/**
 * Creates a minimal SoContextService for channel lifecycle tests.
 * Must live in net.hasor.neta.channel to access package-private constructor of SoContextService.
 * @author 赵永春 (zyc@hasor.net)
 */
public class WriteRetryTestHelper {
    /** Error-path tests inspect the failure and pipeline state after the send completes. */
    public static void awaitCompletion(Future<?> send) throws Exception {
        CompletableFuture<Void> finished = new CompletableFuture<>();
        send.onFinal(done -> finished.complete(null));
        finished.get(3, TimeUnit.SECONDS);
    }

    /** Inspect intermediate state on the encoding worker, before the transport drains the write. */
    public static <T> T onWorker(NetChannel channel, Callable<T> action) throws Exception {
        FutureTask<T> task = new FutureTask<>(action);
        if (!channel.soContext.dispatchSend(channel, task)) {
            throw new IllegalStateException("worker pool stopped");
        }
        return task.get(5, TimeUnit.SECONDS);
    }

    /** Construct a real queued write without exposing the package-private constructor. */
    public static SoSndData sendData(ByteBuf buffer, Future<NetChannel> result) {
        return new SoSndData(buffer.readableBytes(), new Object[] { buffer }, result, null);
    }

    /** Create a minimal SoContextService backed by a small thread pool. */
    public static SoContextService createContextService() {
        NetConfig config = new NetConfig();
        config.setPrintLog(false);
        config.setBufAllocator(ByteBufUtils.DEFAULT_ALLOCATOR);
        config.setThreadFactory((loader, nameTemplate) -> ThreadUtils.threadFactory(loader, nameTemplate, true));
        config.setIoThreads(1);
        config.setTaskThreads(1);
        return new SoContextService(config, null);
    }
}
