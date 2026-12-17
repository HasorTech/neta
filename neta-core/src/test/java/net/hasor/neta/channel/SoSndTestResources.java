/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/** Checks fixture completion before fallback cleanup, retaining only observation references. */
final class SoSndTestResources implements AfterEachCallback {
    private final List<SoSndData>               tasks    = new ArrayList<>();
    private final List<BasicFuture<NetChannel>> results  = new ArrayList<>();
    private final List<ByteBuf>                 observed = new ArrayList<>();

    SoSndData create(long size, ByteBuf[] buffers) {
        BasicFuture<NetChannel> result = new BasicFuture<>();
        SoSndData task = new SoSndData(size, buffers, result, null);
        this.tasks.add(task);
        this.results.add(result);
        for (ByteBuf buffer : buffers) {
            if (buffer != ByteBuf.EMPTY) {
                buffer.retain();
                this.observed.add(buffer);
            }
        }

        return task;
    }

    @Override
    public void afterEach(ExtensionContext context) {
        List<Throwable> failures = new ArrayList<>();
        for (BasicFuture<NetChannel> result : this.results) {
            try {
                Assertions.assertTrue(result.isDone(), "fixture abandoned an unfinished send");
            } catch (Throwable failure) {
                failures.add(failure);
            }
        }
        for (ByteBuf buffer : this.observed) {
            try {
                Assertions.assertEquals(1, buffer.refCnt(), "send retained a fixture-owned reference");
            } catch (Throwable failure) {
                failures.add(failure);
            }
        }
        for (SoSndData task : this.tasks) {
            try {
                task.failed(new SoUnfinishedSndException("test cleanup"));
            } catch (Throwable failure) {
                failures.add(failure);
            }
        }
        for (ByteBuf buffer : this.observed) {
            try {
                buffer.release();
            } catch (Throwable failure) {
                failures.add(failure);
            }
        }
        this.tasks.clear();
        this.results.clear();
        this.observed.clear();
        Assertions.assertAll(failures.stream().map(failure -> () -> {
            throw failure;
        }));
    }
}
